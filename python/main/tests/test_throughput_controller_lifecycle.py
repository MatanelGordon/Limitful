"""Drain, cancel-pending and the grace period when the wait is for time or quota."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    ControllerClosedError,
    CreditsSpent,
    FixedWindow,
    JobCancelledError,
    JobFinished,
    JobRejected,
    ManualQuota,
    SlidingWindow,
    StateChanged,
    ThroughputController,
    TokenBucket,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _stage_of(task: "asyncio.Task[str]") -> str:
    with pytest.raises(JobCancelledError) as info:
        await task
    return info.value.stage


# TC-021: a drain takes nothing new and still obeys the pace until the queue is empty.
# LC-001: queued jobs all run before disposal returns.
# LC-006 (as amended by D-248): a drain with no period cancels nothing.
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
async def test_a_drain_keeps_the_pace(
    strategy: FixedWindow | SlidingWindow | TokenBucket, clock: ManualClock
) -> None:
    starts = Starts(clock)
    controller = ThroughputController(1, 1.0, strategy=strategy, clock=clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()
    with pytest.raises(ControllerClosedError):
        await controller.run(starts.job, "late")
    await clock.advance(2.999)
    assert not closing.done() and starts.times == [0.0, 1.0, 2.0]
    await clock.advance(0.001)
    await closing
    assert starts.times == [0.0, 1.0, 2.0, 3.0]
    assert await asyncio.gather(*tasks) == ["0", "1", "2", "3"]
    assert controller.snapshot().state == "closed"
    assert_nothing_left(controller, clock)


# TC-022 (as amended by D-248): cancel-pending announces every queued job and spends no
# credit for them; a committed job gets the grace period to finish.
# LC-002: queued jobs end as cancelled.
async def test_cancel_pending_spends_nothing_for_queued_jobs(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = ThroughputController(
        1, 10.0, strategy=SlidingWindow(), graceful_shutdown_period=5, clock=clock
    )
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.job, "committed"))
    queued = [spawn(controller.run(bench.job, str(n))) for n in range(2)]
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert [await _stage_of(task) for task in queued] == ["queued", "queued"]
    assert not running.done() and not closing.done()
    assert len(recorder.of_type(CreditsSpent)) == 1
    kinds = [type(event) for event in recorder.events]
    assert kinds.index(StateChanged) < kinds.index(JobFinished)
    bench.release("committed")
    await closing
    assert await running == "committed"
    assert bench.started == ["committed"]
    assert controller.snapshot().totals.cancelled == 2
    assert_nothing_left(controller, clock)


# LC-003 (as amended by D-248): with no period, running work is cancelled at once.
# LC-005 (as amended by D-248: Python has no workers): aclose returns only when every job
# has really ended.
async def test_cancel_pending_with_no_period_cancels_running_work_and_waits_for_it(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = ThroughputController(1, 10.0, strategy=FixedWindow(), clock=clock)
    running = spawn(controller.run(bench.stubborn, "a"))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert await _stage_of(running) == "executing"
    assert not closing.done() and controller.snapshot().in_flight == 1
    bench.release("a")
    await closing
    assert controller.snapshot().available_credits == 0  # the cancelled job spent it
    assert_nothing_left(controller, clock)


# TC-024: submitting after shutdown began fails at once and arms nothing.
# QA-016: an enqueue after shutdown began fails.
# LC-004: both modes refuse new work.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_a_closing_controller_refuses_at_once(
    mode: str, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock)
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.job, "a"))
    await settle()
    closing = asyncio.create_task(
        controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
    )
    await settle()
    timers = clock.pending_timers
    with pytest.raises(ControllerClosedError):
        await controller.run(bench.job, "late")
    assert clock.pending_timers == timers == 0
    assert controller.can_start_now() is False
    assert controller.estimated_start_at() is None
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["controller-closed"]
    bench.release("a")
    await closing
    await asyncio.gather(running, return_exceptions=True)
    assert len(recorder.of_type(CreditsSpent)) == 1
    assert_nothing_left(controller, clock)


# LC-010 (as amended by D-248): escalating a drain cancels every job still queued.
async def test_escalating_a_drain_cancels_the_queue(clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
    await settle()
    draining = asyncio.create_task(controller.aclose())
    await clock.advance(10)
    await controller.aclose(mode="cancel-pending")
    await draining
    assert [await tasks[0], await tasks[1]] == ["0", "1"]
    assert await _stage_of(tasks[2]) == "queued"
    assert_nothing_left(controller, clock)


# LC-011: a drain after cancel-pending restores nothing.
async def test_a_drain_after_cancel_pending_restores_nothing(clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(2)]
    await settle()
    await controller.aclose(mode="cancel-pending")
    await controller.aclose()
    assert await _stage_of(tasks[1]) == "queued"
    await clock.advance(20)
    assert starts.names == ["0"]
    assert_nothing_left(controller, clock)


def _empty_quota(clock: ManualClock, **options: float) -> ThroughputController:
    return ThroughputController(
        10,
        1.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=3, initial_credits=0),
        clock=clock,
        **options,  # type: ignore[arg-type]  # only graceful_shutdown_period
    )


# A drain waits for a quota that only the caller can fill, and the caller still may.
async def test_a_draining_controller_takes_quota(clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = _empty_quota(clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(2)]
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(1_000)
    assert not closing.done()
    assert await controller.adjust_quota(1) == 1
    await settle()
    assert starts.names == ["0"] and not closing.done()
    await controller.adjust_quota(1)
    await closing
    assert await asyncio.gather(*tasks) == ["0", "1"]
    assert_nothing_left(controller, clock)


# D-248: the grace period ends a drain that the quota would hold for ever.
async def test_the_grace_period_ends_a_stuck_drain(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    controller = _empty_quota(clock, graceful_shutdown_period=5)
    controller.subscribe(recorder)
    stuck = spawn(controller.run(starts.job, "stuck"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(5)
    await closing
    assert await _stage_of(stuck) == "queued"
    assert [event.current for event in recorder.of_type(StateChanged)] == [
        "draining",
        "cancelling",
        "closed",
    ]
    assert_nothing_left(controller, clock)


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_waiting_callers_are_turned_away_and_spend_nothing(
    mode: str, clock: ManualClock
) -> None:
    starts = Starts(clock)
    controller = ThroughputController(
        1, 10.0, strategy=SlidingWindow(), max_queued=1, overflow=Wait(max_waiting=2), clock=clock
    )
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
    await settle()
    closing = asyncio.create_task(
        controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
    )
    await settle()
    with pytest.raises(ControllerClosedError):
        await tasks[2]
    await clock.advance(10)
    await closing
    await asyncio.gather(*tasks[:2], return_exceptions=True)
    assert starts.names == (["0", "1"] if mode == "drain" else ["0"])
    assert_nothing_left(controller, clock)


async def test_the_block_form_drains(clock: ManualClock) -> None:
    starts = Starts(clock)

    async def use() -> None:
        async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as inner:
            for n in range(2):
                background.append(spawn(inner.run(starts.job, str(n))))
            await settle()

    background: list[asyncio.Task[str]] = []
    block = asyncio.create_task(use())
    await clock.advance(0.999)
    assert not block.done()
    await clock.advance(0.001)
    await block
    assert starts.times == [0.0, 1.0]
