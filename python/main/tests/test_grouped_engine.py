"""Engine behaviour that grouped arbitration depends on, driven below the controller."""

import asyncio
import sys

import pytest
from _core_helpers import Rig, clean_loop  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import (
    Group,
    GroupedRateController,
    JobCancelledError,
    JobFinished,
    LimitfulEvent,
    TimedOutError,
)
from limitful._options import ParsedJobOptions
from limitful._scheduler import ConcurrencyGate, Job, JobState
from limitful.testing import ManualClock, settle


async def _nothing() -> None:
    return None


async def test_unreserving_a_job_gives_its_queue_the_turn_back(clock: ManualClock) -> None:
    shared = ConcurrencyGate(1)
    rig = Rig(clock, shared)
    reserved: list[Job] = []
    a = rig.scheduler("a", starter=reserved.append)
    b = rig.scheduler("b", starter=reserved.append)
    first = rig.submit(a, _nothing)
    rig.submit(b, _nothing)
    urgent = rig.submit(a, _nothing, ParsedJobOptions(priority=1))
    assert reserved == [first]
    shared.limit = 0  # close the gate, so that it is not offered again at once
    assert a.unreserve(first)
    assert shared.in_use == 0
    shared.limit = 1
    rig.dispatcher.pump()
    assert reserved[-1] is urgent  # still the turn of "a", which came before that of "b"
    while not rig.dispatcher.idle:
        for job in [j for j in reserved if j.state is JobState.RESERVED]:
            (a if job.group == "a" else b).launch(job)
        await settle()
    # "a" earned the first and third turns, "b" the second.
    assert [job.group for job in reserved] == ["a", "a", "b", "a"]
    await rig.close()


# A timeout found while the pump is choosing emits events, and with eager tasks a listener
# can cancel everything right there, including the job already chosen.
@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager tasks arrived in Python 3.12")
async def test_a_shutdown_started_while_the_pump_is_choosing_starts_nothing(
    clock: ManualClock, loop_errors: list[dict[str, object]]
) -> None:
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(getattr(asyncio, "eager_task_factory"))  # noqa: B009
    bench = GroupBench()
    groups = {
        "c": Group(concurrency=1),
        "a": Group(concurrency=1),
        "b": Group(concurrency=1, queue_wait_timeout=1),
    }
    closing: list[asyncio.Task[None]] = []
    try:
        async with opened(
            bench, GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
        ) as limits:

            def stop_on_timeout(event: LimitfulEvent) -> None:
                if isinstance(event, JobFinished) and event.outcome == "timed-out":
                    closing.append(asyncio.create_task(limits.aclose(mode="cancel-pending")))

            limits.subscribe(stop_on_timeout)
            holder, chosen, expiring = submit(limits, bench, "c1", "a1", "b1")
            await settle()
            # The time passes, but the timer has not run when the slot frees.
            clock._now = 2.0
            bench.release("c1")
            results = await asyncio.gather(holder, chosen, expiring, return_exceptions=True)
            await asyncio.gather(*closing)
    finally:
        loop.set_task_factory(previous)
    assert results[0] == "c1"
    assert isinstance(results[1], JobCancelledError)
    assert isinstance(results[2], TimedOutError)
    assert bench.started == ["c1"]
    assert limits.snapshot().in_flight == 0
    assert loop_errors == []
