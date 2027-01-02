"""Shutdown of probes and schedulers, and who closes what."""

import asyncio
import logging
from typing import Any

import pytest
from _probe_helpers import Reader, Stubborn, other_tasks

from limitful import (
    ControllerClosedError,
    Err,
    JobCancelledError,
    Probe,
    ProbeFailed,
    ProbeRefreshed,
    ProbeScheduler,
    StateChanged,
    capture,
)
from limitful._resource import CloseMode
from limitful.testing import EventRecorder, ManualClock, settle

MODES: list[CloseMode] = ["drain", "cancel-pending"]


def _refresh(probe: Probe[int]) -> "asyncio.Task[None]":
    return asyncio.create_task(probe.refresh())


def _assert_cancelled_by_shutdown(task: "asyncio.Task[None]") -> None:
    error = task.exception()
    assert isinstance(error, JobCancelledError)
    assert error.stage == "executing"


@pytest.mark.parametrize("mode", MODES)
async def test_closing_cancels_the_read_and_stops(
    mode: CloseMode,
    clock: ManualClock,
    recorder: EventRecorder,
    loop_errors: list[dict[str, Any]],
) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=clock, name="closing")
    probe.subscribe(recorder)
    await probe.__aenter__()
    waiting = _refresh(probe)
    await settle()

    # Not awaited directly: a read left running would hang the test instead of failing it.
    closing = asyncio.create_task(probe.aclose(mode=mode))
    await settle()

    assert closing.done()
    assert reader.cancelled == 1 and reader.active == 0
    _assert_cancelled_by_shutdown(waiting)
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert not probe.snapshot().refreshing
    assert probe.snapshot().consecutive_failures == 0
    assert recorder.of_type(ProbeFailed) == []
    assert recorder.of_type(StateChanged)[-1].current == "closed"
    await clock.advance(60.0)
    assert reader.calls == 1
    assert loop_errors == []


async def test_closing_between_reads_disarms_the_timer(clock: ManualClock) -> None:
    reader = Reader()
    async with Probe(reader, every=5.0, clock=clock):
        await settle()
        assert clock.pending_timers == 1

    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_shutdown_reaches_capture_as_an_err(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=clock)
    waiting = asyncio.create_task(capture(probe.refresh()))
    await settle()

    await probe.aclose()
    outcome = await waiting

    assert isinstance(outcome, Err) and isinstance(outcome.error, JobCancelledError)


# LC-004: after shutdown began, new work is refused at once, in both modes.
@pytest.mark.parametrize("mode", MODES)
async def test_a_closed_probe_refuses_refresh_and_enter(
    mode: CloseMode, clock: ManualClock
) -> None:
    probe = Probe(Reader(), every=5.0, clock=clock, name="done")
    async with probe:
        await settle()
    await probe.aclose(mode=mode)

    with pytest.raises(ControllerClosedError) as refused:
        await probe.refresh()
    assert refused.value.source == "done"
    with pytest.raises(ControllerClosedError):
        async with probe:
            pytest.fail("a closed probe cannot be entered")


async def test_the_last_value_stays_readable_after_close(clock: ManualClock) -> None:
    async with Probe(Reader(), every=5.0, fresh_for=10.0, clock=clock) as probe:
        await settle()

    await clock.advance(11.0)
    current = probe.current()
    assert current is not None and current.value == 1 and current.age == 11.0
    assert not current.is_fresh


async def test_closing_a_probe_that_was_never_used(clock: ManualClock) -> None:
    probe = Probe(Reader(), every=5.0, clock=clock)

    await probe.aclose()

    with pytest.raises(ControllerClosedError):
        await probe.refresh()


# The caller gets its answer at once; aclose waits for the read to really end.
async def test_aclose_waits_for_a_read_that_is_slow_to_stop(clock: ManualClock) -> None:
    read = Stubborn(value=9)
    probe = Probe(read, every=5.0, clock=clock)
    await probe.__aenter__()
    waiting = _refresh(probe)
    await settle()

    closing = asyncio.create_task(probe.aclose())
    await settle()

    _assert_cancelled_by_shutdown(waiting)
    assert read.cancelled == 1 and not closing.done()
    assert probe.snapshot().refreshing

    read.finish.set()
    await closing
    assert read.ended == 1
    assert probe.current() is None
    assert other_tasks() == set()


# Cancellation: giving up on aclose does not give up the shutdown.
async def test_a_cancelled_aclose_still_closes(clock: ManualClock) -> None:
    read = Stubborn()
    probe = Probe(read, every=5.0, clock=clock)
    await probe.__aenter__()
    await settle()
    closing = asyncio.create_task(probe.aclose())
    await settle()

    closing.cancel()
    await settle()
    assert closing.cancelled()
    assert read.ended == 0

    read.finish.set()
    await probe.aclose(mode="cancel-pending")
    assert read.cancelled == 1 and read.ended == 1
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_escalating_a_drain_is_harmless(clock: ManualClock) -> None:
    read = Stubborn()
    probe = Probe(read, every=5.0, clock=clock)
    await probe.__aenter__()
    await settle()

    draining = asyncio.create_task(probe.aclose())
    await settle()
    escalated = asyncio.create_task(probe.aclose(mode="cancel-pending"))
    await settle()
    read.finish.set()
    await asyncio.gather(draining, escalated)

    assert read.cancelled == 1


# Cancellation inside `async with`: the block's cancellation survives the exit.
async def test_cancelling_the_owner_closes_the_probe(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=clock)

    async def owner() -> None:
        async with probe:
            await probe.refresh()

    task = asyncio.create_task(owner())
    await settle()
    task.cancel()
    await settle()

    assert task.cancelled()
    assert reader.cancelled == 1
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    with pytest.raises(ControllerClosedError):
        await probe.refresh()


async def test_cancelling_the_owner_during_exit_does_not_stop_the_shutdown(
    clock: ManualClock,
) -> None:
    read = Stubborn()
    probe = Probe(read, every=5.0, clock=clock)
    leave = asyncio.Event()

    async def owner() -> None:
        async with probe:
            await leave.wait()

    task = asyncio.create_task(owner())
    await settle()
    leave.set()
    await settle()
    task.cancel()
    await settle()
    assert task.cancelled()

    read.finish.set()
    await probe.aclose()
    assert read.ended == 1
    assert other_tasks() == set()


async def test_a_value_returned_after_close_is_discarded(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    read = Stubborn(value=9)
    read.finish.set()
    probe = Probe(read, every=5.0, clock=clock)
    probe.subscribe(recorder)
    await probe.__aenter__()
    await settle()

    await probe.aclose()

    assert probe.current() is None
    assert recorder.of_type(ProbeRefreshed) == []
    assert recorder.of_type(ProbeFailed) == []


async def test_an_error_raised_while_closing_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    cleanup = OSError("could not close")
    read = Stubborn(error=cleanup)
    read.finish.set()
    probe = Probe(read, every=5.0, clock=clock)
    probe.subscribe(recorder)
    await probe.__aenter__()
    await settle()

    await probe.aclose()

    assert probe.snapshot().last_failure is cleanup
    assert [event.error for event in recorder.of_type(ProbeFailed)] == [cleanup]


async def test_an_error_from_a_read_that_ends_as_the_probe_closes_is_not_lost(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    error = ConnectionError("down")
    ended = asyncio.Event()

    async def read() -> int:
        ended.set()
        raise error

    probe = Probe(read, every=5.0, clock=clock)
    probe.subscribe(recorder)
    await probe.__aenter__()
    await ended.wait()

    await probe.aclose()

    assert probe.snapshot().last_failure is error
    assert [event.error for event in recorder.of_type(ProbeFailed)] == [error]


async def test_a_read_may_close_its_own_probe(clock: ManualClock) -> None:
    probes: list[Probe[int]] = []

    async def read() -> int:
        await probes[0].aclose()
        return 1

    probe = Probe(read, every=5.0, clock=clock)
    probes.append(probe)
    await probe.__aenter__()
    await settle()
    await probe.aclose()

    assert probe.current() is None
    assert clock.pending_timers == 0
    assert other_tasks() == set()


# Ownership: a borrower never closes the scheduler it was given.
async def test_closing_one_probe_leaves_the_shared_scheduler_running(clock: ManualClock) -> None:
    staying = Reader()
    scheduler = ProbeScheduler(clock=clock)

    async with Probe(staying, every=5.0, scheduler=scheduler):
        async with Probe(Reader(), every=1.0, scheduler=scheduler):
            await settle()
        await clock.advance(10.0)
        assert staying.calls == 3

        late = Probe(Reader(), every=5.0, scheduler=scheduler)
        async with late:
            await settle()
            assert late.current() is not None

    assert clock.pending_timers == 0
    assert other_tasks() == set()


@pytest.mark.parametrize("mode", MODES)
async def test_closing_the_scheduler_closes_its_probes(
    mode: CloseMode, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    held, idle, queued = Reader(), Reader(), Reader()
    held.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    resting = Probe(idle, every=5.0, scheduler=scheduler, name="resting")
    busy = Probe(held, every=5.0, scheduler=scheduler, name="busy")
    waiting = Probe(queued, every=5.0, scheduler=scheduler, name="waiting")
    unused = Probe(Reader(), every=5.0, scheduler=scheduler, name="unused")
    await resting.__aenter__()
    await settle()
    await busy.__aenter__()
    await waiting.__aenter__()
    callers = [_refresh(busy), _refresh(waiting)]
    await settle()

    closing = asyncio.create_task(scheduler.aclose(mode=mode))
    await settle()

    assert closing.done()
    for caller in callers:
        _assert_cancelled_by_shutdown(caller)
    assert held.cancelled == 1
    assert queued.calls == 0
    for probe in (resting, busy, waiting, unused):
        with pytest.raises(ControllerClosedError):
            await probe.refresh()
    assert resting.current() is not None
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert loop_errors == []


async def test_closing_the_scheduler_waits_for_every_read(clock: ManualClock) -> None:
    closed_early, attached = Stubborn(), Stubborn()
    scheduler = ProbeScheduler(clock=clock)
    first = Probe(closed_early, every=5.0, scheduler=scheduler)
    second = Probe(attached, every=5.0, scheduler=scheduler)
    await first.__aenter__()
    await second.__aenter__()
    await settle()
    early = asyncio.create_task(first.aclose())
    await settle()

    closing = asyncio.create_task(scheduler.aclose())
    await settle()
    assert not closing.done()
    attached.finish.set()
    await settle()
    assert not closing.done()

    closed_early.finish.set()
    await closing
    await early
    assert closed_early.ended == 1 and attached.ended == 1


async def test_a_probe_cannot_be_entered_on_a_closed_scheduler(clock: ManualClock) -> None:
    scheduler = ProbeScheduler(clock=clock)
    await scheduler.aclose()
    probe = Probe(Reader(), every=5.0, scheduler=scheduler)

    with pytest.raises(ControllerClosedError):
        async with probe:
            pytest.fail("the scheduler is closed")
    await probe.aclose()
    assert other_tasks() == set()


async def test_a_scheduler_need_not_be_entered(clock: ManualClock) -> None:
    async with Probe(Reader(), every=5.0, scheduler=ProbeScheduler(clock=clock)):
        await settle()

    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_the_scheduler_may_exit_before_its_probes(clock: ManualClock) -> None:
    async with (
        Probe(Reader(), every=5.0, scheduler=(scheduler := ProbeScheduler(clock=clock))),
        scheduler,
    ):
        await settle()

    assert clock.pending_timers == 0
    assert other_tasks() == set()


# A loop that is torn down around an unclosed probe leaves nothing behind.
def test_a_loop_may_end_without_closing_the_probe(caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        clock = ManualClock()
        held, queued = Reader(), Reader()
        held.hold()
        scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
        await Probe(Reader(), every=5.0, scheduler=scheduler).__aenter__()
        await settle()
        await Probe(held, every=5.0, scheduler=scheduler).__aenter__()
        await Probe(queued, every=5.0, scheduler=scheduler).__aenter__()
        await settle()
        assert held.calls == 1

    with caplog.at_level(logging.ERROR, logger="asyncio"):
        asyncio.run(main())

    assert caplog.records == []


def test_a_loop_may_end_while_a_caller_waits(caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        reader = Reader()
        reader.hold()
        probe = Probe(reader, every=5.0, clock=ManualClock())
        await probe.__aenter__()
        _ = asyncio.get_running_loop().create_task(probe.refresh())
        await settle()

    with caplog.at_level(logging.ERROR, logger="asyncio"):
        asyncio.run(main())

    assert caplog.records == []


async def test_a_clock_that_fails_is_reported(loop_errors: list[dict[str, Any]]) -> None:
    class Broken(ManualClock):
        async def sleep_until(self, deadline: float, /) -> None:
            if deadline > 100.0:
                raise OSError("no timers")
            await super().sleep_until(deadline)

    clock = Broken()
    async with Probe(Reader(), every=500.0, refresh_timeout=1.0, clock=clock) as probe:
        await settle()

        assert probe.current() is not None
        assert [type(entry["exception"]) for entry in loop_errors] == [OSError]
        loop_errors.clear()


async def test_a_clock_that_fails_during_a_read_fails_that_read(
    loop_errors: list[dict[str, Any]],
) -> None:
    class Broken(ManualClock):
        async def sleep_until(self, deadline: float, /) -> None:
            raise OSError("no timers")

    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=Broken())

    with pytest.raises(OSError, match="no timers"):
        await probe.refresh()
    assert reader.cancelled == 1
    assert other_tasks() == set()
    assert loop_errors == []


async def test_a_scheduler_stays_on_its_loop() -> None:
    scheduler = ProbeScheduler(clock=ManualClock())
    await Probe(Reader(), every=5.0, scheduler=scheduler).refresh()
    foreign = Probe(Reader(), every=5.0, scheduler=scheduler)

    def elsewhere() -> None:
        asyncio.run(foreign.refresh())

    with pytest.raises(RuntimeError, match="another event loop"):
        await asyncio.to_thread(elsewhere)


async def _yield(times: int) -> None:
    for _ in range(times):
        await asyncio.sleep(0)


# Shutdown at every step of a read's ending: nothing is lost, nothing is left.
@pytest.mark.parametrize("steps", range(8))
@pytest.mark.parametrize("fails", [False, True])
async def test_closing_at_any_step_of_a_finishing_read(
    steps: int,
    fails: bool,
    clock: ManualClock,
    recorder: EventRecorder,
    loop_errors: list[dict[str, Any]],
) -> None:
    reader = Reader()
    reader.hold()
    error = ConnectionError("down")
    reader.failure = error if fails else None
    probe = Probe(reader, every=5.0, clock=clock)
    probe.subscribe(recorder)
    await probe.__aenter__()
    waiting = _refresh(probe)
    await settle()

    reader.release()
    await _yield(steps)
    await probe.aclose()
    await settle()

    published = len(recorder.of_type(ProbeRefreshed))
    assert published == (0 if probe.current() is None else 1)
    # A read that ended in an error is recorded however the race went.
    failures = [event.error for event in recorder.of_type(ProbeFailed)]
    assert failures == ([error] if fails else [])
    outcome = waiting.exception()
    if not isinstance(outcome, JobCancelledError):
        assert outcome is (error if fails else None)
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert loop_errors == []


# The caller of refresh() cancelled at every step: its cancellation is never lost
# and the read still ends once.
@pytest.mark.parametrize("steps", range(8))
async def test_cancelling_a_caller_at_any_step(
    steps: int, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    reader = Reader()
    probe = Probe(reader, every=5.0, clock=clock)
    caller = _refresh(probe)
    await _yield(steps)

    finished = caller.done()
    caller.cancel()
    await settle()

    assert caller.cancelled() is not finished
    assert reader.calls == (0 if steps == 0 else 1)
    assert (probe.current() is None) is (steps == 0)
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert loop_errors == []
