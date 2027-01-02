"""`refresh_timeout` bounds the caller's wait, not only the read it asked to stop."""

import asyncio
import contextlib
from typing import Any

import pytest
from _probe_helpers import Reader, Stubborn, other_tasks

from limitful import Probe, ProbeFailed, ProbeRefreshed, ProbeScheduler, TimedOutError
from limitful.testing import EventRecorder, ManualClock, settle


def _refresh(probe: Probe[int]) -> "asyncio.Task[None]":
    return asyncio.create_task(probe.refresh())


def _timeout_of(caller: "asyncio.Task[None]", source: str) -> TimedOutError:
    assert caller.done()
    error = caller.exception()
    assert isinstance(error, TimedOutError)
    assert (error.stage, error.source) == ("execution", source)
    return error


async def test_a_read_that_will_not_stop_does_not_hold_its_caller(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    read = Stubborn()
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock, name="stuck")
    probe.subscribe(recorder)
    first, second = _refresh(probe), _refresh(probe)

    await clock.advance(0.999)
    assert not first.done() and read.cancelled == 0
    await clock.advance(0.001)

    errors = [_timeout_of(first, "stuck"), _timeout_of(second, "stuck")]
    assert errors[0] is not errors[1]
    assert read.cancelled == 1 and read.ended == 0
    snapshot = probe.snapshot()
    assert snapshot.refreshing
    assert snapshot.consecutive_failures == 1
    assert isinstance(snapshot.last_failure, TimedOutError)
    assert snapshot.last_failure not in errors
    assert [event.error for event in recorder.of_type(ProbeFailed)] == [snapshot.last_failure]

    read.finish.set()
    await settle()
    assert probe.snapshot().consecutive_failures == 1
    assert len(recorder.of_type(ProbeFailed)) == 1
    assert clock.pending_timers == 0
    assert other_tasks() == set()
    assert loop_errors == []


async def test_a_caller_of_a_scheduled_read_waits_no_longer_than_that_read(
    clock: ManualClock,
) -> None:
    read = Stubborn()
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock, name="stuck")
    async with probe:
        await clock.advance(0.4)
        caller = _refresh(probe)

        await clock.advance(0.599)
        assert not caller.done()
        await clock.advance(0.001)

        _timeout_of(caller, "stuck")
        read.finish.set()


async def test_a_caller_who_arrives_after_the_timeout_is_told_at_once(
    clock: ManualClock,
) -> None:
    read = Stubborn(value=7)
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock, name="stuck")
    first = _refresh(probe)
    await clock.advance(5.0)

    late = _refresh(probe)
    await settle()

    assert _timeout_of(late, "stuck") is not _timeout_of(first, "stuck")
    assert read.calls == 1
    assert clock.pending_timers == 0
    read.finish.set()
    await settle()
    assert probe.current() is None
    assert other_tasks() == set()


async def test_the_next_read_follows_the_real_end_of_an_overdue_one(clock: ManualClock) -> None:
    read = Stubborn(value=7)
    async with Probe(read, every=5.0, refresh_timeout=1.0, clock=clock) as probe:
        await clock.advance(30.0)
        assert read.calls == 1

        read.finish.set()
        await settle()
        await clock.advance(4.999)
        assert read.calls == 1
        await clock.advance(0.001)
        assert read.calls == 2

        assert probe.current() is None


async def test_what_an_overdue_read_raises_later_is_kept_on_the_recorded_failure(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    cleanup = OSError("could not close")
    read = Stubborn(error=cleanup)
    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock)
    probe.subscribe(recorder)
    caller = _refresh(probe)
    await clock.advance(1.0)
    stored = probe.snapshot().last_failure
    assert caller.done() and stored is not None
    before = stored.__cause__
    assert before is None

    read.finish.set()
    await settle()

    assert probe.snapshot().last_failure is stored
    assert stored.__cause__ is cleanup
    assert probe.snapshot().consecutive_failures == 1
    assert len(recorder.of_type(ProbeFailed)) == 1


async def test_closing_during_an_overdue_read_does_not_count_it_twice(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    cleanup = OSError("could not close")
    finish = asyncio.Event()

    async def read() -> int:
        # Outlasts both cancellations, the timeout's and then the close's.
        while not finish.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await finish.wait()
        raise cleanup

    probe = Probe(read, every=60.0, refresh_timeout=1.0, clock=clock)
    probe.subscribe(recorder)
    await probe.__aenter__()
    await clock.advance(1.0)

    closing = asyncio.create_task(probe.aclose())
    await settle()
    assert not closing.done()
    finish.set()
    await closing

    failure = probe.snapshot().last_failure
    assert isinstance(failure, TimedOutError) and failure.__cause__ is cleanup
    assert probe.snapshot().consecutive_failures == 1
    assert len(recorder.of_type(ProbeFailed)) == 1
    assert recorder.of_type(ProbeRefreshed) == []
    assert loop_errors == []


async def test_a_caller_queued_behind_the_cap_times_out_from_its_own_call(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    busy, queued = Reader(), Reader()
    busy.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=60.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(queued, every=60.0, refresh_timeout=1.0, scheduler=scheduler, name="queued")
    second.subscribe(recorder)
    holding = _refresh(first)
    await clock.advance(2.0)
    one = _refresh(second)
    await clock.advance(0.5)
    two = _refresh(second)

    await clock.advance(0.499)
    assert not one.done()
    await clock.advance(0.001)
    assert not two.done()
    error = _timeout_of(one, "queued")
    await clock.advance(0.499)
    assert not two.done()
    await clock.advance(0.001)

    assert _timeout_of(two, "queued") is not error
    assert queued.calls == 0
    # No read ran, so the probe has nothing to record.
    assert second.snapshot().consecutive_failures == 0
    assert recorder.events == []

    busy.release()
    await holding
    await settle()
    assert queued.calls == 1
    assert second.current() is not None
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_a_read_that_starts_late_does_not_extend_its_callers_wait(
    clock: ManualClock,
) -> None:
    busy, queued = Reader(), Reader()
    busy.hold()
    queued.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=60.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(queued, every=60.0, refresh_timeout=1.0, scheduler=scheduler, name="queued")
    holding = _refresh(first)
    caller = _refresh(second)
    await clock.advance(0.6)
    busy.release()
    await holding
    await settle()
    assert queued.calls == 1

    await clock.advance(0.399)
    assert not caller.done()
    await clock.advance(0.001)

    _timeout_of(caller, "queued")
    # The read itself still has its own full allowance.
    assert queued.cancelled == 0
    queued.release()
    await settle()
    assert second.current() is not None
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_a_read_that_ends_in_time_answers_the_queued_caller(clock: ManualClock) -> None:
    busy, queued = Reader(), Reader()
    busy.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=60.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(queued, every=60.0, refresh_timeout=1.0, scheduler=scheduler)
    holding = _refresh(first)
    caller = _refresh(second)
    await settle()

    busy.release()
    await holding
    await caller

    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_a_cancelled_queued_caller_leaves_no_timer(clock: ManualClock) -> None:
    busy, queued = Reader(), Reader()
    busy.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=60.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(queued, every=60.0, refresh_timeout=1.0, scheduler=scheduler)
    holding = _refresh(first)
    caller = _refresh(second)
    await settle()
    waiting = clock.pending_timers

    caller.cancel()
    await settle()

    assert caller.cancelled()
    assert clock.pending_timers == waiting - 1
    busy.release()
    await holding
    await settle()
    assert queued.calls == 1
    assert other_tasks() == set()


async def test_a_clock_that_fails_while_a_caller_is_queued_reaches_that_caller(
    loop_errors: list[dict[str, Any]],
) -> None:
    class Broken(ManualClock):
        async def sleep_until(self, deadline: float, /) -> None:
            if deadline == 1.0:
                raise OSError("no timers")
            await super().sleep_until(deadline)

    clock = Broken()
    busy = Reader()
    busy.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(busy, every=60.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(Reader(), every=60.0, refresh_timeout=1.0, scheduler=scheduler)
    holding = _refresh(first)
    await settle()

    with pytest.raises(OSError, match="no timers"):
        await second.refresh()

    busy.release()
    await holding
    await settle()
    assert other_tasks() == set()
    assert loop_errors == []
