"""Listeners that act on the scheduler while the pump or a submission is running.

Technical rows, so no case ids.
"""

import asyncio
from functools import partial

import pytest
from _core_helpers import Bench, Rig, clean_loop, spawn  # noqa: F401

from limitful import (
    ControllerClosedError,
    JobFinished,
    JobQueued,
    LimitfulEvent,
    RateController,
)
from limitful._scheduler import ConcurrencyGate, QueueSettings
from limitful.testing import ManualClock, settle


class NeverWakes(ManualClock):
    """Deadlines pass without their timers firing, as on a loop that is running late."""

    async def sleep_until(self, deadline: float, /) -> None:
        await asyncio.Event().wait()


async def test_a_listener_that_ends_the_chosen_job_mid_pump_loses_no_slot() -> None:
    clock = NeverWakes()
    shared = ConcurrencyGate(0)
    rig = Rig(clock, shared)
    one = rig.scheduler("one")
    two = rig.scheduler("two", settings=QueueSettings(queue_wait_timeout=1))
    bench = Bench()
    rig.submit(one, partial(bench.job, "a"))
    rig.submit(two, partial(bench.job, "b"))

    def on_event(event: LimitfulEvent) -> None:
        if isinstance(event, JobFinished) and event.source == "two":
            one.cancel_queued()  # what an eager `aclose(mode="cancel-pending")` does

    rig.hub.subscribe(on_event)
    await clock.advance(2)
    shared.limit = 1
    rig.dispatcher.pump()
    assert shared.in_use == 0
    assert bench.started == []
    await rig.close()


async def test_a_submission_whose_own_pump_closes_the_scheduler_is_refused() -> None:
    clock = NeverWakes()
    rig = Rig(clock)
    gate = ConcurrencyGate(0)
    scheduler = rig.scheduler("q", gate, settings=QueueSettings(max_queued=1, queue_wait_timeout=1))
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "queued"))

    def on_event(event: LimitfulEvent) -> None:
        if isinstance(event, JobFinished):
            gate.limit = 1
            scheduler.close()

    rig.hub.subscribe(on_event)
    await clock.advance(2)
    with pytest.raises(ControllerClosedError):
        rig.submit(scheduler, partial(bench.job, "late"))
    await settle()
    assert bench.started == []
    assert (scheduler.queued, gate.in_use) == (0, 0)
    await rig.close()


async def test_no_admission_after_an_eager_shutdown_began_inside_submit() -> None:
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("eager tasks arrived in Python 3.12")
    loop = asyncio.get_running_loop()
    clock = NeverWakes()
    controller = RateController(1, max_queued=1, queue_wait_timeout=1, clock=clock)
    bench = Bench()
    running = spawn(controller.run(bench.job, "a"))
    await settle()
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    closers: list[asyncio.Task[None]] = []

    def on_event(event: LimitfulEvent) -> None:
        if isinstance(event, JobFinished) and not closers:
            closers.append(asyncio.create_task(controller.aclose(mode="cancel-pending")))

    controller.subscribe(on_event)
    await clock.advance(2)
    loop.set_task_factory(factory)
    try:
        late = asyncio.create_task(controller.run(bench.job, "late"))
    finally:
        loop.set_task_factory(None)
    await settle()
    bench.release_all()
    results = await asyncio.gather(running, queued, late, return_exceptions=True)
    await controller.aclose()
    assert "late" not in bench.started
    assert isinstance(results[2], ControllerClosedError), repr(results[2])


async def test_an_eager_job_runs_outside_the_pump() -> None:
    """Its fan-out is admitted like any other, and no start is reported as queued."""
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("eager tasks arrived in Python 3.12")
    loop = asyncio.get_running_loop()
    events: list[LimitfulEvent] = []
    loop.set_task_factory(factory)
    try:
        async with RateController(4, max_queued=1) as controller:
            controller.subscribe(events.append)

            async def leaf(n: int) -> int:
                await asyncio.sleep(0)
                return n

            async def parent() -> list[int]:
                calls = [asyncio.create_task(controller.run(leaf, n)) for n in range(3)]
                return list(await asyncio.gather(*calls))

            assert await controller.run(parent) == [0, 1, 2]
    finally:
        loop.set_task_factory(None)
    assert not [event for event in events if isinstance(event, JobQueued)]
