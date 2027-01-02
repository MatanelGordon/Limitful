"""Drain, cancel-pending, escalation and the graceful shutdown period."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401

from limitful import (
    ControllerClosedError,
    JobCancelledError,
    JobInfo,
    JobRejected,
    LimitfulEvent,
    RateController,
    StateChanged,
    TimedOutError,
    Wait,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _stage_of(task: "asyncio.Task[str]") -> str:
    with pytest.raises(JobCancelledError) as info:
        await task
    return info.value.stage


# LC-001: drain lets every queued job complete, then disposal returns.
# LC-005 and LC-006 (as amended by D-248: Python has no workers, and a drain with no
# period cancels nothing): aclose returns only after every job has ended.
async def test_drain_runs_everything_queued_before_returning(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(1_000_000)
    for name in ("a", "b"):
        bench.release(name)
        await settle()
        assert not closing.done()
    bench.release("c")
    await closing
    assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    assert bench.cancelled == []
    assert controller.snapshot().state == "closed"
    assert clock.pending_timers == 0


# LC-002: cancel-pending completes queued jobs as cancelled.
# LC-003 (as amended by D-248): running jobs are cancelled, at once with no period.
async def test_cancel_pending_cancels_queued_and_running_at_once(
    recorder: EventRecorder,
) -> None:
    bench = Bench()
    controller = RateController(1)
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.stubborn, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    # Both callers hear at the moment of cancellation, while "a" is still unwinding.
    assert await _stage_of(running) == "executing"
    assert await _stage_of(queued) == "queued"
    assert bench.ended == []
    assert not closing.done()  # aclose waits for the work to really end
    assert controller.snapshot().in_flight == 1
    assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]  # b only
    bench.release("a")
    await closing
    assert [event.outcome for event in finished(recorder.events)] == ["cancelled", "cancelled"]
    assert bench.started == ["a"]
    assert controller.snapshot().totals.cancelled == 2


# LC-003 (as amended by D-248): with a period, running jobs get it first.
async def test_cancel_pending_gives_running_jobs_the_period(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(2, graceful_shutdown_period=5, clock=clock)
    controller.subscribe(recorder)
    quick = spawn(controller.run(bench.job, "quick"))
    slow = spawn(controller.run(bench.stubborn, "slow"))
    queued = spawn(controller.run(bench.job, "queued"))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert queued.done()
    assert await _stage_of(queued) == "queued"
    await clock.advance(4.999)
    assert not slow.done()
    bench.release("quick")
    assert await quick == "quick"
    await clock.advance(0.001)
    assert slow.done()
    assert await _stage_of(slow) == "executing"
    assert not closing.done()
    await clock.advance(2)
    bench.release("slow")
    await closing
    events = {event.duration: event.outcome for event in finished(recorder.events)}
    assert events[7.0] == "cancelled"  # announced when the work ended, not when cancelled
    assert clock.pending_timers == 0


# D-248: a drain with a period cancels what is left when it ends.
async def test_a_drain_past_its_period_turns_into_cancel_pending(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, graceful_shutdown_period=3, clock=clock)
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.job, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(2.999)
    assert not running.done() and not queued.done()
    assert controller.snapshot().state == "draining"
    await clock.advance(0.001)
    await closing
    assert await _stage_of(queued) == "queued"
    assert await _stage_of(running) == "executing"
    assert bench.started == ["a"]
    names = [
        event.current if isinstance(event, StateChanged) else type(event).__name__
        for event in recorder.events
        if not type(event).__name__.startswith(("JobStarted", "JobQueued"))
    ]
    assert names == ["draining", "cancelling", "JobFinished", "JobFinished", "closed"]
    assert clock.pending_timers == 0


async def test_a_drain_within_its_period_cancels_nothing(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, graceful_shutdown_period=3, clock=clock)
    running = spawn(controller.run(bench.job, "a"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(2)
    bench.release("a")
    await closing
    assert await running == "a"
    assert controller.snapshot().state == "closed"
    assert clock.pending_timers == 0


async def test_the_period_counts_from_the_first_aclose(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, graceful_shutdown_period=10, clock=clock)
    running = spawn(controller.run(bench.job, "a"))
    await settle()
    first = asyncio.create_task(controller.aclose())
    await clock.advance(6)
    second = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    again = asyncio.create_task(controller.aclose())
    await clock.advance(3.999)
    assert not running.done()
    await clock.advance(0.001)
    assert await _stage_of(running) == "executing"
    await asyncio.gather(first, second, again)
    assert clock.pending_timers == 0


# LC-004: both modes refuse new enqueues at once.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_both_modes_refuse_new_work_at_once(mode: str) -> None:
    bench = Bench()
    controller = RateController(1)
    running = spawn(controller.run(bench.stubborn, "a"))
    await settle()
    closing = asyncio.create_task(
        controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
    )
    await settle()
    with pytest.raises(ControllerClosedError):
        await controller.run(bench.job, "late")
    assert controller.can_start_now() is False
    assert controller.estimated_start_at() is None
    running.cancel()
    bench.release("a")
    await closing
    await asyncio.gather(running, return_exceptions=True)
    assert bench.started == ["a"]


# LC-010 (as amended by D-248): escalating a drain cancels every queued job; running
# jobs get the rest of the period, or are cancelled at once with none.
async def test_escalating_a_drain_cancels_what_is_queued() -> None:
    bench = Bench()
    controller = RateController(1)
    running = spawn(controller.run(bench.job, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    draining = asyncio.create_task(controller.aclose())
    await settle()
    assert not queued.done()
    await controller.aclose(mode="cancel-pending")
    await draining
    assert await _stage_of(queued) == "queued"
    assert await _stage_of(running) == "executing"
    assert bench.started == ["a"]


async def test_escalation_lets_running_jobs_finish_within_the_period(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, graceful_shutdown_period=5, clock=clock)
    running = spawn(controller.run(bench.job, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    draining = asyncio.create_task(controller.aclose())
    await clock.advance(1)
    escalated = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert await _stage_of(queued) == "queued"
    assert not running.done()
    bench.release("a")
    await asyncio.gather(draining, escalated)
    assert await running == "a"
    assert clock.pending_timers == 0


# LC-011: a drain after cancel-pending restores nothing.
async def test_a_drain_after_cancel_pending_restores_nothing() -> None:
    bench = Bench()
    controller = RateController(1)
    running = spawn(controller.run(bench.stubborn, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    cancelling = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    draining = asyncio.create_task(controller.aclose())
    await settle()
    assert controller.snapshot().state == "cancelling"
    assert controller.snapshot().queued == 0
    bench.release("a")
    await asyncio.gather(cancelling, draining)
    assert await _stage_of(running) == "executing"
    assert await _stage_of(queued) == "queued"
    assert bench.started == ["a"]


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_waiting_callers_are_turned_away_when_shutdown_begins(
    mode: str, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=2))
    controller.subscribe(recorder)
    running, queued, waiter = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
    await settle()
    closing = asyncio.create_task(
        controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
    )
    await settle()
    assert waiter.done()
    with pytest.raises(ControllerClosedError):
        await waiter
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["controller-closed"]
    assert controller.snapshot().waiting_for_queue == 0
    bench.release_all()
    await closing
    await asyncio.gather(running, queued, return_exceptions=True)
    assert "c" not in bench.started


async def test_a_job_that_swallows_cancellation_is_waited_for(
    recorder: EventRecorder,
) -> None:
    release = asyncio.Event()

    async def swallows() -> str:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await release.wait()
        return "finished anyway"

    controller = RateController(1)
    controller.subscribe(recorder)
    running = asyncio.create_task(controller.run(swallows))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert await _stage_of(running) == "executing"
    assert not closing.done()
    assert controller.snapshot().in_flight == 1
    release.set()
    await closing
    (event,) = finished(recorder.events)
    assert (event.outcome, event.error) == ("cancelled", None)


async def test_a_job_is_cancelled_only_once(clock: ManualClock) -> None:
    cleanup = asyncio.Event()
    cancellations = 0

    async def slow_cleanup() -> None:
        nonlocal cancellations
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancellations += 1
            await cleanup.wait()  # a second cancel would interrupt this
            cancellations += 10

    controller = RateController(1, execution_timeout=1, clock=clock)
    running = asyncio.create_task(controller.run(slow_cleanup))
    await clock.advance(1)
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    with pytest.raises(TimedOutError):  # the first reason stands
        await running
    cleanup.set()
    await closing
    assert cancellations == 11


async def test_repeated_and_idle_shutdown_are_harmless(recorder: EventRecorder) -> None:
    controller = RateController(1)
    controller.subscribe(recorder)
    await controller.aclose()
    await controller.aclose()
    await controller.aclose(mode="cancel-pending")
    assert [event.current for event in recorder.of_type(StateChanged)] == ["draining", "closed"]
    with pytest.raises(ControllerClosedError):
        async with controller:
            pytest.fail("a closed controller cannot be entered")


async def test_the_closer_does_not_leak_its_job_into_the_shutdown(clock: ManualClock) -> None:
    seen: list[JobInfo | None] = []
    bench = Bench()
    outer = RateController(1, name="outer")
    inner = RateController(1, name="inner", graceful_shutdown_period=1, clock=clock)
    running = spawn(inner.run(bench.job, "a"))
    await settle()

    def note(event: LimitfulEvent) -> None:
        seen.append(current_job())

    async def close_inner() -> None:
        inner.subscribe(
            lambda event: note(event) if getattr(event, "current", "") == "cancelling" else None
        )
        await inner.aclose()

    closing = asyncio.create_task(outer.run(close_inner))
    await clock.advance(1)
    await closing
    assert seen == [None]  # the grace timer did not inherit the closer's job
    await asyncio.gather(running, return_exceptions=True)
    await outer.aclose()
