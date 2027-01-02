"""A start deadline is the latest acceptable start: exactly then is still in time.

Technical rows on a made-up time-based gate, so no case ids.
"""

import asyncio
from functools import partial

import pytest
from _core_helpers import Bench, OnePerPeriod, Rig, clean_loop  # noqa: F401

from limitful import DeadlineUnreachableError, TimedOutError
from limitful._options import ParsedJobOptions, Wait
from limitful._scheduler import QueueSettings
from limitful.testing import ManualClock


@pytest.mark.parametrize("deadline", [1.0, 0.999])
async def test_a_deadline_equal_to_the_computed_start_is_met(
    deadline: float, clock: ManualClock
) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("q", OnePerPeriod(1))
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"))
    if deadline < 1:
        with pytest.raises(DeadlineUnreachableError):
            rig.submit(scheduler, partial(bench.job, "b"), ParsedJobOptions(deadline=deadline))
        await rig.close()
        return
    rig.submit(scheduler, partial(bench.job, "b"), ParsedJobOptions(deadline=deadline))
    await clock.advance(1)
    assert await asyncio.gather(*rig.calls) == ["a", "b"]
    await rig.close()


async def test_a_waiting_caller_may_still_start_exactly_at_its_deadline(
    clock: ManualClock,
) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler(
        "q", OnePerPeriod(1), settings=QueueSettings(max_queued=1, overflow=Wait(max_waiting=1))
    )
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"))
    rig.submit(scheduler, partial(bench.job, "c"), ParsedJobOptions(deadline=2.0))
    await clock.advance(2)
    assert await asyncio.gather(*rig.calls) == ["a", "b", "c"]
    await rig.close()


async def test_a_job_that_cannot_start_at_its_deadline_is_timed_out_then(
    clock: ManualClock,
) -> None:
    rig = Rig(clock)
    gate = OnePerPeriod(1)
    scheduler = rig.scheduler("q", gate)
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"), ParsedJobOptions(deadline=1.0))
    gate.free_at = 50.0  # the gate changes its mind: nothing can start at 1
    await clock.advance(0.999)
    assert not rig.calls[1].done()
    await clock.advance(0.001)
    assert isinstance(rig.calls[1].exception(), TimedOutError)
    await rig.close()
