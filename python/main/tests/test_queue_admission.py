"""The bounded queue: overflow, the waiting room and the three stage timeouts."""

import asyncio
import contextlib
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401

from limitful import (
    ControllerClosedError,
    JobQueued,
    JobRejected,
    QueueFullError,
    RateController,
    Reject,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
)
from limitful.testing import EventRecorder, ManualClock, settle


# QA-001: enqueue succeeds while the queue is below capacity.
async def test_jobs_are_queued_while_there_is_room(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=2) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(3)]
        await settle()
        assert controller.snapshot().queued == 2
        bench.release_all()
        assert await asyncio.gather(*tasks) == ["0", "1", "2"]
    # The job that started at once never held a queue place.
    assert [event.queue_depth for event in recorder.of_type(JobQueued)] == [1, 2]


# QA-002: in reject mode a full queue fails insertion immediately and never waits.
# QA-003: reject is the default overflow mode with no configuration.
@pytest.mark.parametrize("options", [{"overflow": Reject()}, {}], ids=["explicit", "default"])
async def test_a_full_queue_rejects_at_once(
    options: dict[str, Any], clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, clock=clock, **options) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(bench.job, name)) for name in ("a", "b")]
        await settle()
        refused = spawn(controller.run(bench.job, "c"))
        await settle()
        assert refused.done()  # without any time passing or a slot freeing
        with pytest.raises(QueueFullError) as info:
            await refused
        assert (info.value.source, info.value.job_id) == (controller.name, None)
        assert [event.reason for event in recorder.of_type(JobRejected)] == ["queue-full"]
        assert controller.snapshot().totals.rejected == 1
        bench.release_all()
        await asyncio.gather(*tasks)
    assert bench.started == ["a", "b"]


# QA-004: in wait mode, a caller inside the waiting-caller capacity is admitted once
# space frees.
async def test_a_waiting_caller_is_admitted_when_space_frees(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, overflow=Wait(max_waiting=1)) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(bench.job, name)) for name in ("a", "b", "c")]
        await settle()
        snapshot = controller.snapshot()
        assert (snapshot.queued, snapshot.waiting_for_queue) == (1, 1)
        assert snapshot.totals.accepted == 2  # the waiter has not got in yet
        bench.release("a")
        await settle()
        snapshot = controller.snapshot()
        assert (snapshot.queued, snapshot.waiting_for_queue) == (1, 0)
        bench.release_all()
        assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    assert len(recorder.of_type(JobQueued)) == 2  # b, then c once admitted


# QA-005: queue and bounded waiting room both full rejects the newcomer.
async def test_a_full_waiting_room_rejects_the_newcomer(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, overflow=Wait(max_waiting=1)) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(bench.job, name)) for name in ("a", "b", "c")]
        await settle()
        with pytest.raises(WaitingRoomFullError):
            await controller.run(bench.job, "d")
        assert [event.reason for event in recorder.of_type(JobRejected)] == ["waiting-room-full"]
        bench.release_all()
        await asyncio.gather(*tasks)
    assert "d" not in bench.started


# QA-006: admission order among waiters is not asserted; all of them get in.
async def test_every_waiter_is_eventually_admitted() -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, overflow=Wait(max_waiting=10)) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(8)]
        await settle()
        bench.release_all()
        await asyncio.gather(*tasks)
    assert sorted(bench.started) == [str(n) for n in range(8)]
    assert bench.peak == 1


# QA-007: cancelling while awaiting insertion removes the request for good.
async def test_cancelling_a_waiter_keeps_it_out_of_the_queue(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, overflow=Wait(max_waiting=1)) as controller:
        controller.subscribe(recorder)
        running, queued, waiter = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
        await settle()
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        assert controller.snapshot().waiting_for_queue == 0
        assert controller.snapshot().totals.cancelled == 1
        assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]
        replacement = spawn(controller.run(bench.job, "d"))  # the room is free again
        bench.release_all()
        await asyncio.gather(running, queued, replacement)
    assert "c" not in bench.started


# QA-008: an expired queue-wait timeout removes the item permanently.
async def test_a_queue_wait_timeout_removes_the_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, queue_wait_timeout=5, clock=clock) as controller:
        controller.subscribe(recorder)
        running, queued = [spawn(controller.run(bench.job, name)) for name in ("a", "b")]
        await clock.advance(4.999)
        assert not queued.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await queued
        assert info.value.stage == "queue-wait"
        assert info.value.job_id is not None
        (event,) = finished(recorder.events)
        assert (event.outcome, event.duration) == ("timed-out", 0.0)
        assert isinstance(event.error, TimedOutError)
        assert (event.job_id, event.error.stage) == (info.value.job_id, "queue-wait")
        assert controller.snapshot().queued == 0
        assert controller.snapshot().totals.timed_out == 1
        bench.release_all()
        assert await running == "a"
    assert bench.started == ["a"]
    assert clock.pending_timers == 0


# QA-009: a cancelled queued item never executes.
async def test_a_cancelled_queued_job_never_runs() -> None:
    bench = Bench()
    async with RateController(1, max_queued=3) as controller:
        tasks = [spawn(controller.run(bench.job, name)) for name in ("a", "b", "c")]
        await settle()
        tasks[1].cancel()
        with pytest.raises(asyncio.CancelledError):
            await tasks[1]
        assert controller.snapshot().queued == 1
        bench.release_all()
        assert list(await asyncio.gather(tasks[0], tasks[2])) == ["a", "c"]
    assert bench.started == ["a", "c"]


# QA-010: queue depth never exceeds the configured maximum.
async def test_the_queue_never_exceeds_its_bound() -> None:
    bench = Bench()
    async with RateController(2, max_queued=3, overflow=Wait(max_waiting=50)) as controller:
        depths: list[int] = []
        controller.subscribe(lambda _: depths.append(controller.snapshot().queued))
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(20)]
        await settle()
        for n in range(20):
            bench.release(str(n))
            await settle()
        await asyncio.gather(*tasks)
    assert max(depths) == 3


# QA-011: no overflow path evicts an already-queued item.
@pytest.mark.parametrize("overflow", [Reject(), Wait(max_waiting=1), UnboundedWait()])
async def test_overflow_never_drops_a_queued_job(
    overflow: Reject | Wait | UnboundedWait,
) -> None:
    bench = Bench()
    async with RateController(1, max_queued=2, overflow=overflow) as controller:
        early = [spawn(controller.run(bench.job, name)) for name in ("a", "b", "c")]
        await settle()
        late = [spawn(controller.run(bench.job, str(n))) for n in range(3)]
        await settle()
        bench.release_all()
        assert await asyncio.gather(*early) == ["a", "b", "c"]
        await asyncio.gather(*late, return_exceptions=True)
    assert bench.started[:3] == ["a", "b", "c"]


# QA-012: every admitted item reaches exactly one terminal outcome.
async def test_every_admitted_job_ends_exactly_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()

    async def fail() -> str:
        raise ValueError

    async with RateController(2, max_queued=4, queue_wait_timeout=10, clock=clock) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(bench.job, name, id=name)) for name in ("a", "b", "c", "d")]
        failing = spawn(controller.run(fail, id="e"))
        await settle()
        tasks[2].cancel()  # queued
        tasks[0].cancel()  # running
        await settle()
        bench.release("b", "d")
        await settle()
        timed = spawn(controller.run(bench.job, "f", id="f"))
        again = spawn(controller.run(bench.job, "g", id="g"))
        last = spawn(controller.run(bench.job, "h", id="h"))
        await clock.advance(10)
        bench.release_all()
        await asyncio.gather(*tasks, failing, timed, again, last, return_exceptions=True)
    ended = sorted((event.job_id, event.outcome) for event in finished(recorder.events))
    assert ended == [
        ("a", "cancelled"),
        ("b", "succeeded"),
        ("c", "cancelled"),
        ("d", "succeeded"),
        ("e", "failed"),
        ("f", "succeeded"),
        ("g", "succeeded"),
        ("h", "timed-out"),
    ]
    totals = controller.snapshot().totals
    assert totals.accepted == 8
    assert (totals.succeeded, totals.failed, totals.cancelled, totals.timed_out) == (4, 1, 2, 1)
    assert clock.pending_timers == 0


# QA-013: an expired pre-admission timeout fails the submission before entry.
async def test_a_pre_admission_timeout_fails_before_entry(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), pre_admission_timeout=2, clock=clock
    ) as controller:
        controller.subscribe(recorder)
        running, queued, waiter = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
        await clock.advance(1.999)
        assert not waiter.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await waiter
        assert info.value.stage == "pre-admission"
        assert controller.snapshot().waiting_for_queue == 0
        assert controller.snapshot().totals.accepted == 2
        assert [event.outcome for event in finished(recorder.events)] == ["timed-out"]
        bench.release_all()
        await asyncio.gather(running, queued)
    assert "c" not in bench.started
    assert clock.pending_timers == 0


# QA-014: an expired execution timeout signals cancellation to the running function.
async def test_an_execution_timeout_cancels_the_running_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, execution_timeout=10, clock=clock) as controller:
        controller.subscribe(recorder)
        call = spawn(controller.run(bench.job, "a"))
        await clock.advance(9.999)
        assert not call.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await call
        assert info.value.stage == "execution"
        assert bench.cancelled == ["a"]
        (event,) = finished(recorder.events)
        assert (event.outcome, event.duration, event.error) == ("timed-out", 10.0, None)
    assert clock.pending_timers == 0


async def test_a_job_that_delays_its_unwinding_keeps_the_slot_but_not_the_caller(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, execution_timeout=1, clock=clock) as controller:
        controller.subscribe(recorder)
        slow = spawn(controller.run(bench.stubborn, "slow"))
        following = spawn(controller.run(bench.job, "next"))
        await clock.advance(1)
        assert slow.done()  # the caller hears at once
        with pytest.raises(TimedOutError):
            await slow
        assert controller.snapshot().in_flight == 1
        assert finished(recorder.events) == []  # announced only when the work ends
        assert bench.started == ["slow"]
        await clock.advance(5)
        bench.release("slow")
        await settle()
        assert [event.duration for event in finished(recorder.events)] == [6.0]
        assert bench.started == ["slow", "next"]
        bench.release("next")
        assert await following == "next"
    assert bench.peak == 1


async def test_what_a_timed_out_job_raises_instead_is_only_reported(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    failure = OSError("could not roll back")

    async def messy() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise failure from None

    async def stubbornly_succeeds() -> str:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        return "ignored"

    async with RateController(2, execution_timeout=1, clock=clock) as controller:
        controller.subscribe(recorder)
        first = asyncio.create_task(controller.run(messy))
        second = asyncio.create_task(controller.run(stubbornly_succeeds))
        await clock.advance(1)
        with pytest.raises(TimedOutError):
            await first
        with pytest.raises(TimedOutError):
            await second
    events = finished(recorder.events)
    assert [(event.outcome, event.error) for event in events] == [
        ("timed-out", failure),
        ("timed-out", None),
    ]


# QA-015: the three timeout stages are independent; each fires only in its own window.
async def test_each_stage_timeout_fires_only_in_its_own_window(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(
        1,
        max_queued=1,
        overflow=Wait(max_waiting=2),
        pre_admission_timeout=7,
        queue_wait_timeout=11,
        execution_timeout=23,
        clock=clock,
    ) as controller:
        running, queued, waiting = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
        await clock.advance(7)
        assert waiting.done()  # pre-admission, at 7
        assert not queued.done()
        with pytest.raises(TimedOutError) as first:
            await waiting
        await clock.advance(4)
        assert queued.done()  # queue-wait, at 11
        assert not running.done()
        with pytest.raises(TimedOutError) as second:
            await queued
        await clock.advance(11.999)
        assert not running.done()  # 23 counts from the start, not from the other stages
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as third:
            await running
    stages = [info.value.stage for info in (first, second, third)]
    assert stages == ["pre-admission", "queue-wait", "execution"]
    assert clock.pending_timers == 0


async def test_the_queue_wait_clock_starts_at_admission(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), queue_wait_timeout=10, clock=clock
    ) as controller:
        running, queued, waiter = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
        await clock.advance(8)
        bench.release("a")  # b starts, c gets its queue place at 8
        await settle()
        await clock.advance(9.999)
        assert not waiter.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await waiter
        assert info.value.stage == "queue-wait"
        bench.release_all()
        await asyncio.gather(running, queued)


async def test_queue_wait_no_longer_applies_once_running(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(1, queue_wait_timeout=1, clock=clock) as controller:
        first = spawn(controller.run(bench.job, "a"))
        second = spawn(controller.run(bench.job, "b"))
        await clock.advance(0.5)
        bench.release("a")
        await settle()
        await clock.advance(100)
        assert not second.done()
        bench.release("b")
        assert list(await asyncio.gather(first, second)) == ["a", "b"]


# QA-016: enqueue after shutdown begins fails.
async def test_enqueue_after_shutdown_is_refused(recorder: EventRecorder) -> None:
    async def work() -> str:
        return "x"

    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1))
    controller.subscribe(recorder)
    await controller.aclose()
    with pytest.raises(ControllerClosedError) as info:
        await controller.run(work)
    assert info.value.source == controller.name
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["controller-closed"]


# QA-017: timeout and claim ready together still resolve the item exactly once.
async def test_timeout_and_a_free_slot_at_the_same_instant_resolve_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    ran = 0

    async def hold() -> None:
        await clock.sleep_until(5)  # frees the slot exactly when the next job expires

    async def next_job() -> None:
        nonlocal ran
        ran += 1

    async with RateController(1, queue_wait_timeout=5, clock=clock) as controller:
        controller.subscribe(recorder)
        first = asyncio.create_task(controller.run(hold, id="first"))
        second = asyncio.create_task(controller.run(next_job, id="second"))
        await clock.advance(5)
        await first
        outcome = await asyncio.gather(second, return_exceptions=True)
    events = [event for event in finished(recorder.events) if event.job_id == "second"]
    assert len(events) == 1
    # Either it ran and succeeded, or it timed out and never ran.
    assert (ran, events[0].outcome, type(outcome[0])) in [
        (1, "succeeded", type(None)),
        (0, "timed-out", TimedOutError),
    ]
    assert clock.pending_timers == 0


@pytest.mark.parametrize("job_sleeps_first", [True, False])
async def test_a_job_ending_as_its_timeout_fires_resolves_once(
    job_sleeps_first: bool, clock: ManualClock, recorder: EventRecorder
) -> None:
    async def work() -> str:
        await clock.sleep_until(3)
        return "done"

    async with RateController(1, execution_timeout=3, clock=clock) as controller:
        controller.subscribe(recorder)
        # Both sleepers are due at 3; whichever armed first wakes first.
        others: list[asyncio.Task[None]] = []
        if not job_sleeps_first:
            others.append(asyncio.create_task(clock.sleep_until(3)))
            await settle()
        call = asyncio.create_task(controller.run(work))
        await clock.advance(3)
        outcome = (await asyncio.gather(call, return_exceptions=True))[0]
        await asyncio.gather(*others)
    (event,) = finished(recorder.events)
    assert (event.outcome, outcome == "done") in [("succeeded", True), ("timed-out", False)]
    assert clock.pending_timers == 0


# QA-020: explicit unbounded waiting admits beyond any waiting capacity and reports that
# the memory guarantee is off.
async def test_unbounded_waiting_admits_any_number_of_callers() -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, overflow=UnboundedWait()) as controller:
        assert controller.options.overflow == UnboundedWait()
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(500)]
        await settle()
        assert controller.snapshot().waiting_for_queue == 498
        assert controller.snapshot().totals.rejected == 0
        bench.release_all()
        await asyncio.gather(*tasks)
    assert bench.peak == 1


# QA-022: with no configured bound, 1024 jobs queue and the next is rejected.
async def test_the_default_queue_holds_1024_jobs() -> None:
    bench = Bench()
    async with RateController(1) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(1_025)]
        await settle()
        assert controller.snapshot().queued == 1_024
        with pytest.raises(QueueFullError):
            await controller.run(bench.job, "one too many")
        bench.release_all()
        await asyncio.gather(*tasks)


# QA-023: with no execution timeout configured, running work is never timed out.
async def test_running_work_is_never_timed_out_by_default(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(1, clock=clock) as controller:
        call = spawn(controller.run(bench.job, "a"))
        await clock.advance(10_000_000)
        assert not call.done()
        assert clock.pending_timers == 0
        bench.release("a")
        assert await call == "a"
