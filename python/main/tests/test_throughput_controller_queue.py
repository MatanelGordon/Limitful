"""The shared queue, overflow and timeout stages behind a throughput controller."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    CreditsSpent,
    JobCancelledError,
    JobFinished,
    JobStarted,
    ManualQuota,
    QueueFullError,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _one_per(clock: ManualClock, per: float = 10.0, **options: object) -> ThroughputController:
    return ThroughputController(
        1,
        per,
        strategy=SlidingWindow(),
        clock=clock,
        **options,  # type: ignore[arg-type]  # each test passes real queue options
    )


# QA-001: enqueueing below capacity succeeds.
# QA-002: a full queue rejects at once.
# QA-003: rejecting is the default.
# QA-010: the depth never passes the maximum.
# QA-011: nothing queued is evicted for a newcomer.
async def test_a_full_queue_rejects_the_newcomer(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock, max_queued=2) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await settle()
        assert controller.snapshot().queued == 2
        with pytest.raises(QueueFullError) as info:
            await controller.run(starts.job, "newcomer")
        assert info.value.source == controller.name
        assert controller.snapshot().queued == 2
        await clock.advance(20)
        await asyncio.gather(*tasks)
        assert starts.names == ["0", "1", "2"]


# QA-022: with no bound configured, 1024 jobs queue and the next is rejected.
async def test_the_default_bound_is_1024(clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = _one_per(clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(1025)]
    await settle()
    assert controller.snapshot().queued == 1024
    with pytest.raises(QueueFullError):
        await controller.run(starts.job, "one too many")
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
    assert_nothing_left(controller, clock)


# QA-004: a waiting caller gets in when a place frees.
# QA-005: a full waiting room rejects the newcomer.
# QA-006: every waiter gets in; no order among them is asserted.
async def test_wait_mode_holds_callers_outside_the_queue(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock, max_queued=1, overflow=Wait(max_waiting=2)) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await settle()
        assert controller.snapshot().waiting_for_queue == 2
        with pytest.raises(WaitingRoomFullError):
            await controller.run(starts.job, "newcomer")
        await clock.advance(30)
        assert sorted(await asyncio.gather(*tasks)) == ["0", "1", "2", "3"]
        assert starts.times == [0.0, 10.0, 20.0, 30.0]


# QA-020: unbounded waiting admits past any waiting-room size.
async def test_unbounded_waiting_admits_everyone(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock, 1.0, max_queued=1, overflow=UnboundedWait()) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(20)]
        await settle()
        assert controller.snapshot().waiting_for_queue == 18
        await clock.advance(19)
        assert len(await asyncio.gather(*tasks)) == 20


# QA-007: cancelling a waiting caller removes it for good; it spends nothing.
# QA-009: a cancelled queued job never runs.
async def test_cancelled_callers_never_run(clock: ManualClock, recorder: EventRecorder) -> None:
    starts = Starts(clock)
    async with _one_per(clock, max_queued=1, overflow=Wait(max_waiting=1)) as controller:
        controller.subscribe(recorder)
        first = spawn(controller.run(starts.job, "first"))
        queued = spawn(controller.run(starts.job, "queued"))
        waiting = spawn(controller.run(starts.job, "waiting"))
        await settle()
        waiting.cancel()
        queued.cancel()
        await settle()
        assert (controller.snapshot().queued, controller.snapshot().waiting_for_queue) == (0, 0)
        await clock.advance(100)
        await first
        assert starts.names == ["first"] and len(recorder.of_type(CreditsSpent)) == 1
        assert_nothing_left(controller, clock)


# QA-008: an expired queue-wait timeout removes the job permanently.
async def test_a_queue_wait_timeout_is_final(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock, queue_wait_timeout=10) as controller:
        await controller.run(starts.job, "first")
        late = spawn(controller.run(starts.job, "late"))
        await clock.advance(10)  # the credit is back at the very moment the wait runs out
        with pytest.raises(TimedOutError):
            await late
        await clock.advance(100)
        assert starts.names == ["first"]
        assert controller.snapshot().available_credits == 1


# QA-013: a pre-admission timeout fails before entry.
# QA-015: each stage fires only in its own window.
async def test_each_timeout_stage_has_its_own_window(clock: ManualClock) -> None:
    bench = Bench()
    async with _one_per(
        clock,
        max_queued=1,
        overflow=Wait(max_waiting=1),
        pre_admission_timeout=2,
        queue_wait_timeout=30,
        execution_timeout=5,
    ) as controller:
        running = spawn(controller.run(bench.job, "running"))
        queued = spawn(controller.run(bench.job, "queued"))
        waiting = spawn(controller.run(bench.job, "waiting"))
        await clock.advance(1.999)
        assert not waiting.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as outside:
            await waiting
        assert outside.value.stage == "pre-admission"
        await clock.advance(3)
        with pytest.raises(TimedOutError) as executing:
            await running
        assert executing.value.stage == "execution"
        await clock.advance(5)  # "queued" starts at 10, after 10 s in the queue
        assert bench.started == ["running", "queued"]
        await clock.advance(5)
        with pytest.raises(TimedOutError) as second:
            await queued
        assert second.value.stage == "execution"
        assert "waiting" not in bench.started
        assert_nothing_left(controller, clock)


# QA-014: an execution timeout cancels the running function; its credit stays spent.
async def test_an_execution_timeout_cancels_the_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with _one_per(clock, execution_timeout=3) as controller:
        controller.subscribe(recorder)
        call = spawn(controller.run(bench.job, "slow"))
        await clock.advance(3)
        with pytest.raises(TimedOutError):
            await call
        assert bench.cancelled == ["slow"]
        assert controller.snapshot().available_credits == 0
        assert [event.outcome for event in finished(recorder.events)] == ["timed-out"]


# QA-023: with no execution timeout configured, running work is never timed out.
async def test_running_work_has_no_default_timeout(clock: ManualClock) -> None:
    bench = Bench()
    async with _one_per(clock) as controller:
        call = spawn(controller.run(bench.job, "slow"))
        await clock.advance(1_000_000)
        assert not call.done() and clock.pending_timers == 0
        bench.release("slow")
        await call


# QA-012: every admitted job reaches exactly one end.
# QA-017: a timeout that ties with the start still resolves the job once.
async def test_every_admitted_job_ends_exactly_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    controller = _one_per(clock, queue_wait_timeout=20)
    controller.subscribe(recorder)
    tasks = [spawn(controller.run(starts.job, str(n), id=str(n))) for n in range(5)]
    await settle()
    tasks[4].cancel()
    await clock.advance(20)  # "2" is due and out of time at the same instant
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
    ended = [event.job_id for event in recorder.of_type(JobFinished)]
    assert sorted(ended) == ["0", "1", "2", "3", "4"]
    started = [event.job_id for event in recorder.of_type(JobStarted)]
    assert started == starts.names == ["0", "1"]
    assert_nothing_left(controller, clock)


# QA-021 (as amended by D-248): cancelling the caller of a running job cancels the job at
# once; the caller hears without waiting for it to unwind.
async def test_cancelling_the_caller_cancels_the_running_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with _one_per(clock) as controller:
        controller.subscribe(recorder)
        call = spawn(controller.run(bench.stubborn, "a"))
        await settle()
        call.cancel()
        with pytest.raises(asyncio.CancelledError):
            await call
        assert bench.cancelled == ["a"] and bench.ended == []
        assert controller.snapshot().in_flight == 1
        bench.release("a")
        await settle()
        assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]
        await clock.advance(10)
        assert controller.snapshot().available_credits == 1
        assert_nothing_left(controller, clock)


# A job that a manual quota holds can still be cancelled by shutdown, with its stage.
async def test_a_job_held_by_the_quota_is_cancelled_as_queued(clock: ManualClock) -> None:
    starts = Starts(clock)
    quota = ManualQuota(capacity=1, initial_credits=0)
    controller = _one_per(clock, quota=quota)
    call = spawn(controller.run(starts.job, "held"))
    await settle()
    await controller.aclose(mode="cancel-pending")
    with pytest.raises(JobCancelledError) as info:
        await call
    assert info.value.stage == "queued"
    assert_nothing_left(controller, clock)
