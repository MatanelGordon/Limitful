"""An application may run its loop with `asyncio.eager_task_factory` (3.12+).

A task then runs its first step inside `create_task`, before the code that
created it has recorded it.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from _probe_helpers import other_tasks

from limitful import JobCancelledError, Probe
from limitful.testing import ManualClock, settle


@pytest_asyncio.fixture
async def eager() -> AsyncIterator[None]:
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("asyncio.eager_task_factory needs Python 3.12")
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(factory)
    try:
        yield
    finally:
        loop.set_task_factory(previous)


@pytest.mark.usefixtures("eager")
async def test_a_read_is_recorded_before_it_runs(clock: ManualClock) -> None:
    refreshing: list[bool] = []
    probes: list[Probe[None]] = []

    async def read() -> None:
        refreshing.append(probes[0].snapshot().refreshing)

    probe = Probe(read, every=5.0, clock=clock)
    probes.append(probe)
    async with probe:
        await clock.advance(5.0)
        await probe.refresh()

    assert refreshing == [True, True, True]
    assert clock.pending_timers == 0
    assert other_tasks() == set()


@pytest.mark.usefixtures("eager")
async def test_a_read_that_closes_its_probe_at_once_is_cancelled(clock: ManualClock) -> None:
    probes: list[Probe[None]] = []
    ends: list[str] = []

    async def read() -> None:
        try:
            await probes[0].aclose()
        except asyncio.CancelledError:
            # The shutdown it asked for cancels it; a plain return would mean
            # aclose reported "closed" while this read was still running.
            ends.append("cancelled")
            raise
        ends.append("returned")

    probe = Probe(read, every=5.0, clock=clock)
    probes.append(probe)

    with pytest.raises(JobCancelledError):
        await probe.refresh()
    await probe.aclose()
    await settle()

    assert ends == ["cancelled"]
    assert clock.pending_timers == 0
    assert other_tasks() == set()
