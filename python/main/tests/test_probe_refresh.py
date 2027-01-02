"""`refresh()`, read failures, the read timeout, and caller cancellation."""

import asyncio
from collections.abc import Awaitable
from typing import Any

import pytest
from _probe_helpers import Reader, Stubborn, other_tasks

from limitful import (
    Err,
    LimitfulEvent,
    Ok,
    Probe,
    ProbeFailed,
    ProbeRefreshed,
    ProbeScheduler,
    QueueFullError,
    TaskFailedError,
    TimedOutError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _refresh(probe: Probe[int]) -> "asyncio.Task[None]":
    return asyncio.create_task(probe.refresh())


async def test_refresh_without_entering_reads_once_and_schedules_nothing(
    clock: ManualClock,
) -> None:
    reader = Reader()
    probe = Probe(reader, every=5.0, clock=clock)

    await probe.refresh()

    current = probe.current()
    assert current is not None and current.value == 1
    await clock.advance(60.0)
    assert reader.calls == 1
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_entering_after_a_manual_refresh_reads_again_and_schedules(
    clock: ManualClock,
) -> None:
    reader = Reader()
    probe = Probe(reader, every=5.0, clock=clock)
    await probe.refresh()

    async with probe:
        await settle()
        assert reader.calls == 2
        await clock.advance(5.0)
        assert reader.calls == 3


async def test_refresh_and_enter_share_one_first_read(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=clock)
    waiting = _refresh(probe)
    await settle()

    async with probe:
        await settle()
        assert reader.calls == 1
        reader.release()
        await waiting
        await clock.advance(5.0)
        assert reader.calls == 2


async def test_concurrent_callers_share_one_read(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()

    async with Probe(reader, every=5.0, clock=clock) as probe:
        await settle()
        callers = [_refresh(probe) for _ in range(3)]
        await settle()
        assert reader.calls == 1
        assert not any(caller.done() for caller in callers)

        reader.release()
        await asyncio.gather(*callers)

        assert reader.calls == 1
        assert reader.peak == 1


async def test_refresh_between_ticks_reads_now_and_restarts_the_interval(
    clock: ManualClock,
) -> None:
    reader = Reader()

    async with Probe(reader, every=5.0, clock=clock) as probe:
        await clock.advance(3.0)
        await probe.refresh()
        assert reader.calls == 2

        await clock.advance(4.999)
        assert reader.calls == 2
        await clock.advance(0.001)
        assert reader.calls == 3


async def test_a_failed_read_raises_its_own_exception_to_every_caller(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    reader = Reader()
    reader.hold()
    error = ConnectionError("down")
    reader.failure = error
    probe = Probe(reader, every=5.0, clock=clock)
    first, second = _refresh(probe), _refresh(probe)
    await settle()

    reader.release()
    await asyncio.wait([first, second])

    assert first.exception() is error
    assert second.exception() is error
    assert probe.snapshot().last_failure is error
    assert loop_errors == []


async def test_a_background_failure_is_not_raised_anywhere(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    reader = Reader()
    reader.failure = ConnectionError("down")

    async with Probe(reader, every=5.0, clock=clock) as probe:
        probe.subscribe(recorder)
        await clock.advance(10.0)

        assert reader.calls == 3
        assert [event.consecutive_failures for event in recorder.of_type(ProbeFailed)] == [1, 2, 3]
        assert loop_errors == []


# ER-004: the read's failure is wrapped as task-failed by capture().
# ER-005: the wrapper exposes the original failure.
async def test_capture_wraps_the_reads_failure(clock: ManualClock) -> None:
    reader = Reader()
    error = ConnectionError("down")
    reader.failure = error
    probe = Probe(reader, every=5.0, clock=clock, name="database")

    outcome = await capture(probe.refresh())

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is error
    assert outcome.error.source == "database"
    assert outcome.error.job_id is None
    with pytest.raises(ConnectionError):
        outcome.unwrap()


async def test_capture_returns_ok_for_a_successful_refresh(clock: ManualClock) -> None:
    probe = Probe(Reader(), every=5.0, clock=clock)

    assert await capture(probe.refresh()) == Ok(None)


async def test_a_library_error_raised_by_the_read_is_still_the_reads_failure(
    clock: ManualClock,
) -> None:
    reader = Reader()
    reader.failure = QueueFullError(source="inner")

    outcome = await capture(Probe(reader, every=5.0, clock=clock, name="outer").refresh())

    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert outcome.error.source == "outer"
    assert outcome.error.cause is reader.failure


async def test_a_read_that_raises_before_returning_an_awaitable_fails_the_same_way(
    clock: ManualClock,
) -> None:
    def read() -> Awaitable[int]:
        raise KeyError("no such thing")

    probe = Probe(read, every=5.0, clock=clock)

    with pytest.raises(KeyError):
        await probe.refresh()
    assert probe.snapshot().consecutive_failures == 1


# PB-009: by default a read is cancelled when one interval elapses.
async def test_a_read_is_cancelled_after_one_interval_by_default(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=5.0, clock=clock, name="slow")
    probe.subscribe(recorder)

    async with probe:
        waiting = _refresh(probe)
        await clock.advance(4.999)
        assert reader.cancelled == 0 and not waiting.done()

        await clock.advance(0.001)

        assert reader.cancelled == 1
        error = waiting.exception()
        assert isinstance(error, TimedOutError) and isinstance(error, TimeoutError)
        assert error.stage == "execution" and error.source == "slow"
        stored = probe.snapshot().last_failure
        assert isinstance(stored, TimedOutError) and str(stored) == str(error)
        assert recorder.of_type(ProbeFailed)[0].error is stored
        assert probe.current() is None
    assert clock.pending_timers == 0


async def test_refresh_timeout_bounds_each_read(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=60.0, refresh_timeout=0.5, clock=clock)
    waiting = asyncio.create_task(capture(probe.refresh()))

    await clock.advance(0.499)
    assert not waiting.done()
    await clock.advance(0.001)

    outcome = waiting.result()
    assert isinstance(outcome, Err) and isinstance(outcome.error, TimedOutError)
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_a_read_that_returns_after_its_timeout_is_still_a_timeout(
    clock: ManualClock,
) -> None:
    read = Stubborn(value=7)
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock)
    waiting = _refresh(probe)
    await clock.advance(1.0)
    # The caller is answered at the deadline, before the read has ended.
    assert read.cancelled == 1 and isinstance(waiting.exception(), TimedOutError)

    read.finish.set()
    await settle()

    assert probe.current() is None
    assert probe.snapshot().consecutive_failures == 1


async def test_an_error_raised_while_timing_out_stays_attached(clock: ManualClock) -> None:
    cleanup = OSError("could not close")
    read = Stubborn(error=cleanup)
    read.finish.set()
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock)
    waiting = _refresh(probe)

    await clock.advance(1.0)

    error = waiting.exception()
    assert isinstance(error, TimedOutError)
    assert error.__cause__ is cleanup


# A CancelledError nobody asked for is a failed read, not the end of the probe.
async def test_a_stray_cancelled_error_is_a_failed_read(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    reader = Reader()
    reader.failure = asyncio.CancelledError()

    async with Probe(reader, every=5.0, clock=clock) as probe:
        probe.subscribe(recorder)
        await settle()

        failure = probe.snapshot().last_failure
        assert isinstance(failure, RuntimeError)
        assert isinstance(failure.__cause__, asyncio.CancelledError)
        assert recorder.of_type(ProbeFailed)[0].error is failure

        outcome = await capture(probe.refresh())
        assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)

        reader.failure = None
        await clock.advance(5.0)
        assert probe.current() is not None
        assert loop_errors == []


async def test_any_other_base_exception_is_a_failed_read(clock: ManualClock) -> None:
    class Abort(BaseException):
        pass

    reader = Reader()
    reader.failure = Abort()
    probe = Probe(reader, every=5.0, clock=clock)

    with pytest.raises(RuntimeError, match="Abort"):
        await probe.refresh()


# OB-001: each probe event fires with its documented payload.
async def test_events_carry_their_documented_fields(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    reader = Reader()
    reader.hold()
    async with Probe(reader, every=5.0, clock=clock, name="depth") as probe:
        probe.subscribe(recorder)
        await clock.advance(2.0)
        reader.release()
        await settle()
        error = ConnectionError("down")
        reader.failure = error
        await clock.advance(5.0)

    refreshed, failed = recorder.events[:2]
    assert refreshed == ProbeRefreshed("depth", 2.0, generation=1, duration=2.0)
    assert failed == ProbeFailed("depth", 7.0, error=error, consecutive_failures=1)


# Cancellation: a caller that stops waiting never stops the shared read.
async def test_a_cancelled_caller_leaves_the_shared_read_running(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()

    async with Probe(reader, every=5.0, clock=clock) as probe:
        leaving, staying = _refresh(probe), _refresh(probe)
        await settle()

        leaving.cancel()
        await settle()

        assert leaving.cancelled()
        assert reader.cancelled == 0 and reader.active == 1
        reader.release()
        await staying
        assert reader.calls == 1
        current = probe.current()
        assert current is not None and current.value == 1


async def test_a_read_whose_only_caller_left_still_publishes(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    reader = Reader()
    reader.hold()
    reader.failure = ConnectionError("down")
    probe = Probe(reader, every=5.0, clock=clock)
    caller = _refresh(probe)
    await settle()

    caller.cancel()
    await settle()
    reader.release()
    await settle()

    assert caller.cancelled()
    assert probe.snapshot().consecutive_failures == 1
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert loop_errors == []


async def test_a_caller_cancelled_while_the_read_waits_for_capacity(clock: ManualClock) -> None:
    busy, queued = Reader(), Reader()
    busy.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=5.0, scheduler=scheduler)
    second = Probe(queued, every=5.0, scheduler=scheduler)
    holding = _refresh(first)
    await settle()
    caller = _refresh(second)
    await settle()
    assert queued.calls == 0

    caller.cancel()
    await settle()
    assert caller.cancelled()

    busy.release()
    await holding
    await settle()
    assert queued.calls == 1
    assert second.current() is not None
    assert clock.pending_timers == 0


async def test_cancellation_that_meets_the_result_still_reaches_the_caller(
    clock: ManualClock,
) -> None:
    probe = Probe(Reader(), every=5.0, clock=clock)
    caller = _refresh(probe)

    def cancel(_event: LimitfulEvent) -> None:
        caller.cancel()

    probe.subscribe(cancel)
    await settle()

    assert caller.cancelled()
    assert probe.current() is not None


async def test_a_probe_stays_on_its_loop() -> None:
    probe = Probe(Reader(), every=5.0, clock=ManualClock())
    await probe.refresh()

    def elsewhere() -> None:
        asyncio.run(probe.refresh())

    with pytest.raises(RuntimeError, match="another event loop"):
        await asyncio.to_thread(elsewhere)
