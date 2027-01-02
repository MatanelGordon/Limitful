"""A real `RateController` as the borrowed `controller=`."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    Compensation,
    ControllerClosedError,
    Err,
    JobFinished,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


@pytest.fixture(autouse=True)
async def nothing_left_behind(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> AsyncIterator[None]:
    """Every test ends with no armed timer, no error and no task left."""
    yield
    await settle()
    assert clock.pending_timers == 0
    assert loop_errors == []
    assert asyncio.all_tasks() == {asyncio.current_task()}


# OB-006: the controller's events name the batch function, not the library's wrapper
async def test_the_controllers_events_name_the_batch_function(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async def bulk_insert(items: Sequence[str]) -> list[str | Exception]:
        return list(items)

    async with (
        RateController(1, clock=clock) as rate,
        make(kind, bulk_insert, clock=clock, size=1, controller=rate) as acc,
    ):
        rate.subscribe(recorder)
        await acc.submit("a")
    assert [event.task_name for event in recorder.of_type(JobFinished)] == ["bulk_insert"]


# AA-021: the controller bounds the calls, and unwanted batches leave its queue
async def test_an_emptied_batch_leaves_the_controllers_queue(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with (
        RateController(1, max_queued=5, clock=clock) as rate,
        make(kind, batch, clock=clock, size=2, max_concurrent_batches=3, controller=rate) as acc,
    ):
        tasks = await start(acc, *"abcdef")
        assert batch.calls == [["a", "b"]]
        assert rate.snapshot().queued == 2
        for task in tasks[2:5]:
            task.cancel()
        await settle()
        assert rate.snapshot().queued == 1  # c and d are gone, and so is their job
        await batch.release()
        assert batch.calls == [["a", "b"], ["f"]]
        await batch.open()


async def test_the_controllers_refusal_is_a_copy_per_item(kind: Kind, clock: ManualClock) -> None:
    hold = asyncio.Event()
    async with (
        RateController(1, max_queued=1, clock=clock, name="inner") as rate,
        RateController(5, clock=clock, name="outer") as outer,
        make(kind, Batch(), clock=clock, size=3, controller=rate) as acc,
    ):
        blockers = [asyncio.create_task(rate.run(hold.wait)) for _ in range(2)]
        await settle()
        try:
            through_outer, second, third = await asyncio.gather(
                capture(outer.run(acc.submit, "a")),
                capture(acc.submit("b")),
                capture(acc.submit("c")),
            )
            assert isinstance(through_outer, Err)
            assert isinstance(through_outer.error, TaskFailedError)
            assert isinstance(second, Err) and isinstance(third, Err)
            assert type(second.error) is type(third.error) is QueueFullError
            assert second.error is not third.error
        finally:
            hold.set()  # or the exit would drain the blockers forever
        await asyncio.gather(*blockers)


async def test_the_controllers_shutdown_reaches_every_caller(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    seen: list[Compensation[str, str]] = []

    async def compensate(context: Compensation[str, str]) -> None:
        seen.append(context)

    rate = RateController(1, max_queued=5, clock=clock)
    async with make(
        kind,
        batch,
        clock=clock,
        size=2,
        max_concurrent_batches=2,
        controller=rate,
        compensate=compensate,
    ) as acc:
        tasks = await start(acc, *"abcd")
        await rate.aclose(mode="cancel-pending")
        errors = [await failure_of(task) for task in tasks]
        stages = [getattr(error, "stage", None) for error in errors]
        assert stages == ["executing", "executing", "queued", "queued"]
        assert len({id(error) for error in errors}) == 4
        assert [entry.item for context in seen for entry in context.affected] == ["a", "b"]
        late = [await failure_of(task) for task in await start(acc, "e", "f")]
        assert all(isinstance(error, ControllerClosedError) for error in late)
        assert late[0] is not late[1]


async def test_the_controllers_execution_timeout_releases_the_callers(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    seen: list[Compensation[str, str]] = []

    async def compensate(context: Compensation[str, str]) -> None:
        seen.append(context)

    async with (
        RateController(1, execution_timeout=1.0, clock=clock) as rate,
        make(kind, batch, clock=clock, size=2, controller=rate, compensate=compensate) as acc,
    ):
        tasks = await start(acc, "a", "b")
        await clock.advance(0.999)
        assert not any(task.done() for task in tasks)
        await clock.advance(0.001)
        first, second = [await failure_of(task) for task in tasks]
        assert isinstance(first, TimedOutError) and isinstance(second, TimedOutError)
        assert first.stage == second.stage == "execution"
        assert first is not second
        assert batch.cancelled == 1
        assert [context.batch_timed_out for context in seen] == [True]
