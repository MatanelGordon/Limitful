"""Events and snapshots."""

import asyncio
import dataclasses
from collections.abc import Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, make, start

from limitful import (
    AccumulatorSnapshot,
    BatchFinished,
    BatchStarted,
    JobFinished,
    JobQueued,
    JobStarted,
    LimitfulEvent,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


# OB-001: each documented event fires once, with its payload
async def test_the_events_of_one_batch(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2, name="b") as acc:
        acc.subscribe(recorder)
        await start(acc, "a")
        await clock.advance(0.25)
        await start(acc, "b")
        await clock.advance(0.5)
        await batch.release()

    assert [type(event) for event in recorder.events[:6]] == [
        JobQueued,
        JobQueued,
        BatchStarted,
        JobFinished,
        JobFinished,
        BatchFinished,
    ]
    assert recorder.of_type(JobStarted) == []  # a controller event only
    assert {event.source for event in recorder.events} == {"b"}
    (started,) = recorder.of_type(BatchStarted)
    assert started.size == 2
    assert started.weight == (None if kind == "plain" else 2)
    assert started.occurred_at == 0.25
    (finished,) = recorder.of_type(BatchFinished)
    assert (finished.batch_id, finished.outcome, finished.duration) == (
        started.batch_id,
        "succeeded",
        0.5,
    )
    for event in recorder.of_type(JobFinished):
        assert (event.task_name, event.group, event.duration, event.error) == (
            "Batch",
            None,
            0.5,
            None,
        )


# OB-002: with no subscriber the behaviour is the same and nothing throws
async def test_no_listener_changes_nothing(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    async with make(kind, Batch(), clock=clock, size=2) as acc:
        assert list(await asyncio.gather(acc.submit("a"), acc.submit("b"))) == ["A", "B"]
    assert loop_errors == []


# OB-003: a throwing listener breaks nothing
async def test_a_throwing_listener_is_isolated(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    def broken(_event: LimitfulEvent) -> None:
        raise RuntimeError("listener")

    async with make(kind, Batch(), clock=clock, size=2) as acc:
        acc.subscribe(broken)
        assert list(await asyncio.gather(acc.submit("a"), acc.submit("b"))) == ["A", "B"]
    assert loop_errors
    assert all(str(context["exception"]) == "listener" for context in loop_errors)


# OB-004, OB-005: snapshots match behaviour and never change afterwards
async def test_snapshots(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    weight = None if kind == "plain" else 0
    async with make(kind, batch, clock=clock, size=3, max_queued=20) as acc:
        empty = acc.snapshot()
        assert (empty.queued, empty.current_batch_size, empty.in_flight_batches) == (0, 0, 0)
        assert empty.queued_weight == weight

        tasks = await start(acc, *"abcde")
        busy = acc.snapshot()
        assert (busy.queued, busy.current_batch_size, busy.in_flight_batches) == (2, 2, 1)
        assert busy.queued_weight == (None if kind == "plain" else 2)
        assert (busy.totals.accepted, busy.totals.started) == (5, 3)

        await start(acc, "f", "g")
        backlog = acc.snapshot()
        assert (backlog.queued, backlog.current_batch_size) == (4, 3)

        await batch.open()
        await clock.advance(1.0)
        assert all(task.done() for task in tasks)

    assert (empty.totals.accepted, busy.totals.succeeded, busy.queued) == (0, 0, 2)
    assert acc.snapshot().totals.succeeded == 7
    assert isinstance(busy, AccumulatorSnapshot)
    with pytest.raises(dataclasses.FrozenInstanceError):
        busy.queued = 0  # type: ignore[misc]  # the point of the assertion


# OB-006: payloads are values
async def test_event_payloads_are_frozen(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async with make(kind, Batch(), clock=clock, size=1) as acc:
        acc.subscribe(recorder)
        await acc.submit("a")
    for event in recorder.events:
        with pytest.raises(dataclasses.FrozenInstanceError):
            event.source = "other"  # type: ignore[misc]  # the point of the assertion


# OB-008: every announced non-execution shows in the events
async def test_non_executions_are_observable(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    acc = make(
        kind,
        batch,
        clock=clock,
        size=1,
        interval=0.5,
        max_queued=2,
        overflow=Wait(max_waiting=2),
        queue_wait_timeout=1.0,
        pre_admission_timeout=0.5,
    )
    acc.subscribe(recorder)
    await start(acc, "a")
    queued = await start(acc, "cancelled", "expires")
    waiting = await start(acc, "gives-up", "never-admitted")
    waiting[0].cancel()
    await clock.advance(0.5)
    queued[0].cancel()
    await clock.advance(0.5)
    await batch.open()
    await acc.aclose()
    for task in waiting + queued:
        await settle()
        assert task.done()

    assert [event.outcome for event in recorder.of_type(JobFinished)] == [
        "cancelled",
        "timed-out",
        "cancelled",
        "timed-out",
        "succeeded",
    ]


# A listener may call back into the accumulator.
async def test_a_listener_that_submits_more_work(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    extra: list[asyncio.Task[str]] = []

    async with make(kind, batch, clock=clock, size=2) as acc:

        def more(event: LimitfulEvent) -> None:
            if isinstance(event, BatchStarted) and not extra:
                extra.append(asyncio.create_task(acc.submit("again")))

        acc.subscribe(more)
        await start(acc, "a", "b")
        await clock.advance(1.0)

    assert batch.calls == [["a", "b"], ["again"]]
    assert extra[0].result() == "AGAIN"


async def test_generated_names_and_task_names(clock: ManualClock, kind: Kind) -> None:
    from functools import partial

    async def named(prefix: str, items: Sequence[str]) -> list[str | Exception]:
        return [prefix + item for item in items]

    recorder = EventRecorder()
    async with make(kind, partial(named, ">"), clock=clock, size=1) as acc:
        acc.subscribe(recorder)
        assert await acc.submit("a") == ">a"

    assert acc.name.startswith("accumulator-" if kind == "plain" else "weighted-accumulator-")
    assert recorder.of_type(JobQueued)[0].task_name == "named"


async def test_a_dropped_subscription_stops_receiving(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async with make(kind, Batch(), clock=clock, size=1) as acc:
        with acc.subscribe(recorder):
            await acc.submit("a")
        count = len(recorder.events)
        await acc.submit("b")
    assert len(recorder.events) == count
