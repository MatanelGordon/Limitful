"""Rules every utility shares: copies per caller, no inherited job, one refresh schedule."""

import asyncio
from collections.abc import Awaitable

import pytest
from _probe_helpers import Reader, other_tasks

from limitful import (
    ControllerClosedError,
    JobCancelledError,
    JobInfo,
    Probe,
    ProbeScheduler,
    TimedOutError,
    current_job,
)
from limitful._options import reset_current_job, set_current_job
from limitful.testing import ManualClock, settle


async def _error_of(awaitable: Awaitable[None]) -> Exception:
    try:
        await awaitable
    except Exception as error:
        return error
    raise AssertionError("expected a failure")


# A library-made outcome is a new instance per caller, so that one caller's outer
# controller marking it cannot change what another caller's capture() reports.
async def test_each_caller_gets_its_own_timeout_error(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=60.0, refresh_timeout=1.0, clock=clock, name="slow")
    callers = [asyncio.create_task(_error_of(probe.refresh())) for _ in range(2)]

    await clock.advance(1.0)

    first, second = (caller.result() for caller in callers)
    stored = probe.snapshot().last_failure
    assert isinstance(first, TimedOutError) and isinstance(second, TimedOutError)
    assert isinstance(stored, TimedOutError)
    assert len({id(first), id(second), id(stored)}) == 3
    for error in (first, second):
        assert (error.stage, error.source, error.job_id) == ("execution", "slow", None)
        assert str(error) == str(stored)
        assert error.__cause__ is stored.__cause__


async def test_each_caller_gets_its_own_shutdown_error(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    probe = Probe(reader, every=60.0, clock=clock)
    callers = [asyncio.create_task(_error_of(probe.refresh())) for _ in range(2)]
    await settle()

    await probe.aclose()

    first, second = await asyncio.gather(*callers)
    assert isinstance(first, JobCancelledError) and isinstance(second, JobCancelledError)
    assert first is not second


def _job() -> JobInfo:
    return JobInfo(id="job-1", controller="api", task_name="handler", group=None)


# A probe's reads belong to no job, even when a job is what caused them.
async def test_a_read_sees_no_current_job(clock: ManualClock) -> None:
    seen: list[JobInfo | None] = []

    async def read() -> None:
        seen.append(current_job())

    token = set_current_job(_job())
    try:
        async with Probe(read, every=5.0, clock=clock) as probe:
            await settle()
            await probe.refresh()
            await clock.advance(5.0)
            assert current_job() == _job()
    finally:
        reset_current_job(token)

    assert seen == [None, None, None]


async def test_a_timer_armed_by_aclose_inside_a_job_carries_no_job(clock: ManualClock) -> None:
    seen: list[JobInfo | None] = []

    async def read() -> None:
        seen.append(current_job())

    scheduler = ProbeScheduler(clock=clock)
    async with Probe(read, every=7.0, scheduler=scheduler):
        await settle()
        sooner = Probe(Reader(), every=5.0, scheduler=scheduler)
        await sooner.__aenter__()
        await settle()

        async def close_from_a_job() -> None:
            set_current_job(_job())
            # Closing the sooner probe re-arms the shared timer from inside the job.
            await sooner.aclose()

        await asyncio.create_task(close_from_a_job())
        await clock.advance(14.0)

    assert seen == [None, None, None]


# A second or nested entry starts nothing: no extra read, no second schedule.
async def test_a_nested_async_with_does_not_start_a_second_refresh_loop(
    clock: ManualClock,
) -> None:
    reader = Reader()
    probe = Probe(reader, every=5.0, clock=clock)

    async with probe:
        await clock.advance(3.0)
        async with probe:
            await settle()
            assert reader.calls == 1
            assert clock.pending_timers == 1
            await clock.advance(2.0)
            assert reader.calls == 2
            await clock.advance(5.0)
            assert reader.calls == 3
            assert clock.pending_timers == 1

        # Leaving ANY block closes the probe, the inner one included.
        with pytest.raises(ControllerClosedError):
            await probe.refresh()
        assert clock.pending_timers == 0
        await clock.advance(30.0)
        assert reader.calls == 3

    assert other_tasks() == set()


async def test_entering_again_between_reads_reads_nothing_at_once(clock: ManualClock) -> None:
    reader = Reader()
    probe = Probe(reader, every=5.0, clock=clock)
    try:
        for _ in range(3):
            await probe.__aenter__()
            await clock.advance(1.0)

        assert reader.calls == 1
        assert clock.pending_timers == 1
        await clock.advance(20.0)
        assert reader.calls == 5
    finally:
        await probe.aclose()
