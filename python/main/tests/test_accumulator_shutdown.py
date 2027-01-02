"""Drain, cancel-pending, and the escalation between them."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    AsyncAccumulator,
    BatchFinished,
    BatchStarted,
    Compensation,
    ControllerClosedError,
    JobCancelledError,
    JobFinished,
    JobInfo,
    JobRejected,
    StateChanged,
    TimedOutError,
    Wait,
    WeightedAsyncAccumulator,
    current_job,
)
from limitful._options import reset_current_job, set_current_job
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


@pytest.fixture(autouse=True)
async def nothing_left_behind(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> AsyncIterator[None]:
    """Every lifecycle test ends with no armed timer, no error and no task left."""
    yield
    await settle()
    assert clock.pending_timers == 0
    assert loop_errors == []
    assert asyncio.all_tasks() == {asyncio.current_task()}


async def closing(acc: Any, **kwargs: Any) -> "asyncio.Task[None]":
    task = asyncio.create_task(acc.aclose(**kwargs))
    await settle()
    return task


# AA-018, LC-001: drain flushes what accumulated, including a partial batch
async def test_drain_flushes_the_partial_batch(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")

    assert batch.calls == [["a", "b"]]
    assert [task.result() for task in tasks] == ["A", "B"]
    assert [event.reason for event in recorder.of_type(BatchStarted)] == ["shutdown"]
    assert [event.current for event in recorder.of_type(StateChanged)] == ["draining", "closed"]
    assert clock.pending_timers == 0
    assert clock.now() == 0.0
    assert loop_errors == []


# LC-001, LC-006: drain waits for running batches and runs the whole backlog
async def test_drain_waits_for_the_backlog(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=2)
    tasks = await start(acc, *"abcde")
    close = await closing(acc)

    for _ in range(2):
        await batch.release()
        assert not close.done()
    await batch.release()

    assert close.done()
    assert batch.calls == [["a", "b"], ["c", "d"], ["e"]]
    assert batch.cancelled == 0
    assert all(task.done() for task in tasks)
    await settle()
    assert len(asyncio.all_tasks()) == 1


# LC-001: queued items still obey their queue-wait timeout while draining
async def test_queue_wait_timeouts_run_during_a_drain(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1, queue_wait_timeout=2.0)
    tasks = await start(acc, "a", "b")
    close = await closing(acc)

    await clock.advance(2.0)
    assert isinstance(await failure_of(tasks[1]), TimedOutError)
    await batch.release()
    assert close.done()
    assert batch.calls == [["a"]]


# QA-016, LC-004: nothing new is admitted once closing began, and waiting callers are refused
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_closing_refuses_new_and_waiting_callers(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, mode: Any
) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=3))
    acc.subscribe(recorder)
    tasks = await start(acc, "a", "b", "waiting")
    close = await closing(acc, mode=mode)

    assert isinstance(await failure_of(tasks[2]), ControllerClosedError)
    with pytest.raises(ControllerClosedError):
        await acc.submit("late")
    await batch.open()
    await close
    assert ["waiting"] not in batch.calls
    reasons = [event.reason for event in recorder.of_type(JobRejected)]
    assert reasons == ["controller-closed", "controller-closed"]


# AA-019, AA-036, LC-002: cancel-pending cancels queued items and running batches
async def test_cancel_pending(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=2, name="b")
    acc.subscribe(recorder)
    running = await start(acc, "a", "b")
    queued = await start(acc, "c")

    await acc.aclose(mode="cancel-pending")

    for task in running:
        error = await failure_of(task)
        assert isinstance(error, JobCancelledError)
        assert (error.stage, error.source) == ("executing", "b")
    error = await failure_of(queued[0])
    assert isinstance(error, JobCancelledError)
    assert error.stage == "queued"
    # LC-003 (as amended by D-187): running batches are cancelled
    assert batch.cancelled == 1
    assert batch.calls == [["a", "b"]]
    assert [event.outcome for event in recorder.of_type(BatchFinished)] == ["cancelled"]
    assert [event.outcome for event in recorder.of_type(JobFinished)] == ["cancelled"] * 3
    assert [event.current for event in recorder.of_type(StateChanged)] == ["cancelling", "closed"]
    assert clock.pending_timers == 0
    assert loop_errors == []
    assert len(asyncio.all_tasks()) == 1


# AA-019: callers are released at once; aclose waits until the batch has really ended
async def test_cancel_pending_waits_for_a_batch_that_cleans_up(
    kind: Kind, clock: ManualClock
) -> None:
    cleaning = asyncio.Event()
    cleaned = asyncio.Event()

    async def slow_to_stop(items: Sequence[str]) -> list[str | Exception]:
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await cleaned.wait()
        return list(items)

    acc = make(kind, slow_to_stop, clock=clock, size=1)
    tasks = await start(acc, "a")
    close = await closing(acc, mode="cancel-pending")

    assert cleaning.is_set()
    assert isinstance(await failure_of(tasks[0]), JobCancelledError)
    assert not close.done()
    assert acc.snapshot().in_flight_batches == 1
    cleaned.set()
    await settle()
    assert close.done()


# AA-019: a batch that swallows its cancellation does not overturn the callers' outcome
async def test_a_batch_that_ignores_cancellation(kind: Kind, clock: ManualClock) -> None:
    release = asyncio.Event()

    async def stubborn(items: Sequence[str]) -> list[str | Exception]:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        return list(items)

    acc = make(kind, stubborn, clock=clock, size=1)
    tasks = await start(acc, "a")
    close = await closing(acc, mode="cancel-pending")

    assert isinstance(await failure_of(tasks[0]), JobCancelledError)
    assert not close.done()
    release.set()
    await settle()
    assert close.done()


# LC-010 (as amended by D-187), D-241: cancel-pending escalates a drain
async def test_cancel_pending_escalates_a_drain(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1)
    tasks = await start(acc, "a", "b", "c")
    drain = await closing(acc)

    await acc.aclose(mode="cancel-pending")

    assert drain.done()
    assert batch.cancelled == 1
    assert batch.calls == [["a"]]
    stages = [(await failure_of(task)).stage for task in tasks]  # type: ignore[attr-defined]  # all are JobCancelledError
    assert stages == ["executing", "queued", "queued"]


# LC-011: a drain after cancel-pending restores nothing
async def test_a_drain_after_cancel_pending_changes_nothing(kind: Kind, clock: ManualClock) -> None:
    release = asyncio.Event()

    async def stubborn(items: Sequence[str]) -> list[str | Exception]:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        return list(items)

    acc = make(kind, stubborn, clock=clock, size=1)
    tasks = await start(acc, "a", "b")
    first = await closing(acc, mode="cancel-pending")
    second = await closing(acc, mode="drain")
    release.set()
    await settle()

    assert first.done() and second.done()
    for task in tasks:
        assert isinstance(await failure_of(task), JobCancelledError)


async def test_cancelling_aclose_does_not_stop_the_shutdown(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1)
    tasks = await start(acc, "a", "b")
    close = await closing(acc)

    close.cancel()
    await settle()
    assert close.cancelled()

    await batch.open()
    await acc.aclose()
    assert [task.result() for task in tasks] == ["A", "B"]


async def test_leaving_the_block_on_an_error_still_drains(kind: Kind, clock: ManualClock) -> None:
    # The library's own classes: what `make` returns cancels when its block fails.
    batch = Batch()
    own: AsyncAccumulator[str, str] = (
        AsyncAccumulator(batch, max_batch_size=5, accumulation_interval=1.0, clock=clock)
        if kind == "plain"
        else WeightedAsyncAccumulator(
            batch,
            weight=lambda _item: 1,
            max_batch_weight=5,
            over_max="reject",
            accumulation_interval=1.0,
            clock=clock,
        )
    )
    tasks: list[asyncio.Task[str]] = []
    with pytest.raises(KeyError):
        async with own as acc:
            tasks = await start(acc, "a")
            raise KeyError("boom")
    assert tasks[0].result() == "A"


async def test_closing_an_unused_accumulator(kind: Kind, clock: ManualClock) -> None:
    acc = make(kind, Batch(), clock=clock)
    await acc.aclose(mode="cancel-pending")
    await acc.aclose()
    assert clock.pending_timers == 0


# A task the loop cancels from outside still leaves no caller waiting.
async def test_a_batch_task_cancelled_from_outside_settles_its_callers(
    kind: Kind, clock: ManualClock
) -> None:
    inside: list[asyncio.Task[Any]] = []

    async def remember(items: Sequence[str]) -> list[str | Exception]:
        current = asyncio.current_task()
        assert current is not None
        inside.append(current)
        await asyncio.Event().wait()
        return list(items)

    async with make(kind, remember, clock=clock, size=2) as acc:
        tasks = await start(acc, "a", "b")
        inside[0].cancel()
        await settle()
        for task in tasks:
            assert isinstance(await failure_of(task), JobCancelledError)
        assert acc.snapshot().in_flight_batches == 0


# Work started by a shutdown belongs to its batch, never to whoever called aclose.
async def test_shutdown_work_does_not_inherit_the_closers_job(
    kind: Kind, clock: ManualClock
) -> None:
    seen: list[JobInfo | None] = []

    async def look(items: Sequence[str]) -> list[str | Exception]:
        seen.append(current_job())
        await asyncio.Event().wait()
        return list(items)

    async def compensate(context: Compensation[str, str]) -> None:
        seen.append(current_job())

    acc = make(kind, look, clock=clock, size=5, compensate=compensate, name="b")
    tasks = await start(acc, "a")

    async def close_from_a_job() -> None:
        token = set_current_job(JobInfo("outer", "someone", "task", None))
        try:
            drain = asyncio.create_task(acc.aclose())
            await settle()
            await acc.aclose(mode="cancel-pending")
            await drain
        finally:
            reset_current_job(token)

    await close_from_a_job()
    await failure_of(tasks[0])

    assert [info.controller for info in seen if info is not None] == ["b", "b"]
    assert len(seen) == 2


# Each caller gets its own instance of a library-made outcome, so one caller's
# outer controller marking it cannot turn another's into a task failure.
@pytest.mark.parametrize("cause", ["cancel-pending", "batch-timeout", "queue-wait"])
async def test_library_outcomes_are_not_shared_between_callers(
    kind: Kind, clock: ManualClock, cause: str
) -> None:
    batch = Batch(gated=True)
    options: dict[str, Any] = {}
    if cause == "batch-timeout":
        options["batch_execution_timeout"] = 1.0
    if cause == "queue-wait":
        options["queue_wait_timeout"] = 1.0
    acc = make(kind, batch, clock=clock, size=2, interval=0.5, **options)
    tasks = await start(acc, "a", "b", "c", "d")
    if cause == "cancel-pending":
        await acc.aclose(mode="cancel-pending")
    else:
        await clock.advance(1.0)
        await batch.open()
        await clock.advance(1.0)
        await acc.aclose()

    errors = [task.exception() for task in tasks if task.exception() is not None]
    assert len(errors) >= 2
    assert len({id(error) for error in errors}) == len(errors)


# INV-7: a batch closed in the same tick as the shutdown is never called.
async def test_cancel_pending_before_the_batch_has_started(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    acc = make(kind, batch, clock=clock, size=1)
    task = asyncio.create_task(acc.submit("a"))
    await asyncio.sleep(0)
    await acc.aclose(mode="cancel-pending")

    error = await failure_of(task)
    assert isinstance(error, JobCancelledError)
    assert error.stage == "queued"
    assert batch.calls == []


# INV-7: callers that all cancel in the tick their batch closed leave nothing to call.
async def test_a_batch_whose_callers_all_cancel_is_never_called(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=2) as acc:
        acc.subscribe(recorder)
        tasks = [asyncio.create_task(acc.submit(item)) for item in "ab"]
        await asyncio.sleep(0)
        for task in tasks:
            task.cancel()
        await settle()

    assert batch.calls == []
    assert recorder.of_type(BatchStarted) == []
    assert [event.outcome for event in recorder.of_type(JobFinished)] == ["cancelled"] * 2
    assert clock.pending_timers == 0


# INV-10: a cancel-pending close cannot overturn a result the function has already returned
async def test_cancel_pending_in_the_tick_the_function_returned(
    kind: Kind, clock: ManualClock
) -> None:
    closing: list[asyncio.Task[None]] = []

    async def batch(items: Sequence[str]) -> list[str | Exception]:
        closing.append(asyncio.create_task(acc.aclose(mode="cancel-pending")))
        return [item.upper() for item in items]

    acc = make(kind, batch, clock=clock, size=1)
    (task,) = await start(acc, "a")
    await asyncio.gather(*closing)
    assert task.result() == "A"


# The helper's classes: a failed assertion must fail, not hang on a gate nobody opens.
async def test_a_failed_test_block_leaves_at_once(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    with pytest.raises(AssertionError):
        async with make(kind, batch, clock=clock, size=1) as acc:
            await start(acc, "a", "b")
            raise AssertionError
    assert batch.calls == [["a"]]
