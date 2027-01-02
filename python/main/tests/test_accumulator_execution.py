"""What a caller's signals do once its item is in a running batch."""

import asyncio
from collections.abc import Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    BatchFinished,
    BatchStarted,
    JobFinished,
    JobInfo,
    TaskFailedError,
    TimedOutError,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


# AA-024, AA-035: an item timeout settles that caller only; the batch runs on
async def test_item_execution_timeout_settles_one_caller(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2, item_execution_timeout=2.0, name="b") as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a")
        await clock.advance(0.5)
        tasks += await start(acc, "b")  # the batch starts now, so both deadlines do

        await clock.advance(1.999)
        assert not tasks[0].done()
        await clock.advance(0.001)

        for task in tasks:
            error = await failure_of(task)
            assert isinstance(error, TimedOutError)
            assert (error.stage, error.source) == ("execution", "b")
        assert batch.running == 1
        assert acc.snapshot().in_flight_batches == 1
        await batch.release()

    assert batch.cancelled == 0
    assert batch.returned == 1
    assert [event.outcome for event in recorder.of_type(BatchFinished)] == ["succeeded"]
    assert [event.outcome for event in recorder.of_type(JobFinished)] == ["timed-out"] * 2
    assert clock.pending_timers == 0


# AA-025, AA-035: cancelling one caller in a running batch neither cancels nor delays the rest
async def test_cancelling_a_running_item_releases_only_that_caller(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")

        tasks[1].cancel()
        await settle()

        assert tasks[1].cancelled()
        assert batch.running == 1
        assert batch.cancelled == 0
        assert not tasks[0].done()
        await batch.release()
        assert (tasks[0].result(), tasks[2].result()) == ("A", "C")

    assert [event.outcome for event in recorder.of_type(JobFinished)] == [
        "cancelled",
        "succeeded",
        "succeeded",
    ]
    assert loop_errors == []


# AA-025: when every caller is gone, the batch still finishes and holds its slot
async def test_a_batch_with_no_callers_left_still_finishes(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2) as acc:
        tasks = await start(acc, "a", "b")
        for task in tasks:
            task.cancel()
        later = await start(acc, "c")
        await clock.advance(1.0)

        assert batch.calls == [["a", "b"]]
        await batch.release()
        assert batch.calls == [["a", "b"], ["c"]]
        await batch.open()
        assert later[0].result() == "C"
    assert batch.cancelled == 0


# AA-014: a batch timeout settles every pending caller, leaves the function running,
# and holds the slot until it returns
async def test_batch_execution_timeout(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2, batch_execution_timeout=5.0, name="b") as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")
        later = await start(acc, "c")

        await clock.advance(4.999)
        assert not tasks[0].done()
        await clock.advance(0.001)

        for task in tasks:
            error = await failure_of(task)
            assert isinstance(error, TimedOutError)
            assert error.stage == "execution"
        assert batch.running == 1
        assert batch.calls == [["a", "b"]]
        assert recorder.of_type(BatchFinished) == []

        await clock.advance(10.0)
        assert batch.calls == [["a", "b"]]  # the slot is still held
        await batch.release()
        assert batch.calls == [["a", "b"], ["c"]]
        await batch.open()
        assert later[0].result() == "C"

    assert [event.outcome for event in recorder.of_type(BatchFinished)] == [
        "timed-out",
        "succeeded",
    ]
    assert batch.cancelled == 0
    assert clock.pending_timers == 0
    assert loop_errors == []


# AA-014: the timed-out callers' outcome is a library error under capture
async def test_a_timeout_is_not_a_task_failure(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, batch_execution_timeout=1.0) as acc:
        task = asyncio.create_task(capture(acc.submit("a")))
        await clock.advance(1.0)
        outcome = await task
        await batch.open()
    assert isinstance(outcome.error, TimedOutError)  # type: ignore[union-attr]  # it failed
    assert not isinstance(outcome.error, TaskFailedError)  # type: ignore[union-attr]  # it failed


# AA-020: each item ends exactly once even when its batch fails after it timed out
async def test_a_late_batch_failure_does_not_reach_a_timed_out_caller(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    def boom(_items: Sequence[str]) -> list[str]:
        raise RuntimeError("late")

    batch = Batch(boom, gated=True)
    async with make(kind, batch, clock=clock, size=2, item_execution_timeout=1.0) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")
        await clock.advance(1.0)
        await batch.release()

    for task in tasks:
        assert isinstance(await failure_of(task), TimedOutError)
    assert len(recorder.of_type(JobFinished)) == 2
    assert loop_errors == []


# AA-016: the item timeout does not run while the item is only queued
async def test_item_execution_timeout_does_not_cover_the_queue(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, item_execution_timeout=3.0) as acc:
        await start(acc, "a")
        queued = await start(acc, "b")

        await clock.advance(10.0)
        assert not queued[0].done()
        await batch.release()
        await clock.advance(2.999)
        assert not queued[0].done()
        await clock.advance(0.001)
        assert isinstance(await failure_of(queued[0]), TimedOutError)
        await batch.open()
    assert clock.pending_timers == 0


# The page's current_job(): the batch function can tell which batch it is.
async def test_the_batch_function_sees_its_batch_as_the_current_job(
    clock: ManualClock, kind: Kind, recorder: EventRecorder
) -> None:
    seen: list[JobInfo | None] = []

    def look(items: Sequence[str]) -> list[str | Exception]:
        seen.append(current_job())
        return list(items)

    async with make(kind, Batch(look), clock=clock, size=1, name="b") as acc:
        acc.subscribe(recorder)
        await acc.submit("a")

    info = seen[0]
    assert info is not None
    assert info.id == recorder.of_type(BatchStarted)[0].batch_id
    assert (info.controller, info.group) == ("b", None)
    assert current_job() is None


# AA-020, QA-012: every item reaches exactly one outcome under mixed signals
async def test_every_item_reaches_one_outcome(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind,
        batch,
        clock=clock,
        size=3,
        max_queued=8,
        queue_wait_timeout=2.5,
        item_execution_timeout=2.0,
        batch_execution_timeout=3.0,
    ) as acc:
        acc.subscribe(recorder)
        tasks: list[asyncio.Task[str]] = []
        for round_number in range(8):
            tasks += await start(acc, *[f"{round_number}-{n}" for n in range(4)])
            tasks[-2].cancel()
            await clock.advance(0.9)
            if batch.running:
                await batch.release()
        await batch.open()
        await clock.advance(10.0)

    assert all(task.done() for task in tasks)
    finished = [event.job_id for event in recorder.of_type(JobFinished)]
    totals = acc.snapshot().totals
    assert len(finished) == len(set(finished)) == totals.accepted
    assert totals.accepted + totals.rejected >= len(tasks)
    assert totals.succeeded + totals.failed + totals.cancelled + totals.timed_out == len(finished)
    assert clock.pending_timers == 0
    assert loop_errors == []
    await settle()
    assert len(asyncio.all_tasks()) == 1


# A timeout that falls due after the function returned does not overturn its result.
async def test_a_batch_timeout_in_the_tick_the_function_returned(
    kind: Kind, clock: ManualClock
) -> None:
    async def batch(items: Sequence[str]) -> list[str | Exception]:
        # Registered before the timeout's own sleeper, so it wakes first.
        await clock.sleep_until(1.0)
        return [item.upper() for item in items]

    async with make(kind, batch, clock=clock, size=1, batch_execution_timeout=1.0) as acc:
        (task,) = await start(acc, "a")
        await clock.advance(1.0)
        assert task.result() == "A"
