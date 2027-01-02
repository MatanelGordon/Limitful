"""Reads that misbehave: waiting for themselves, and refusing to be cancelled."""

import asyncio
import contextlib
from collections.abc import Awaitable, Callable

import pytest
from _probe_helpers import Reader, other_tasks

from limitful import ControllerClosedError, Probe, ProbeScheduler
from limitful.testing import ManualClock, settle


async def _directly(probe: Probe[int]) -> None:
    await probe.refresh()


async def _through_another_task(probe: Probe[int]) -> None:
    await asyncio.gather(probe.refresh())


@pytest.mark.parametrize("wait", [_directly, _through_another_task], ids=["direct", "task"])
async def test_a_read_that_awaits_its_own_refresh_is_told_so(
    wait: Callable[[Probe[int]], Awaitable[None]], clock: ManualClock
) -> None:
    probes: list[Probe[int]] = []

    async def read() -> int:
        await wait(probes[0])
        return 1

    probe = Probe(read, every=5.0, clock=clock, name="self")
    probes.append(probe)
    caller = asyncio.create_task(probe.refresh())
    await settle()

    assert caller.done()
    error = caller.exception()
    assert isinstance(error, RuntimeError) and "own read" in str(error)
    assert probe.snapshot().last_failure is error
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_two_reads_that_await_each_other_are_told_so(clock: ManualClock) -> None:
    probes: list[Probe[int]] = []

    async def first() -> int:
        await probes[1].refresh()
        return 1

    async def second() -> int:
        await probes[0].refresh()
        return 2

    probes.extend(Probe(read, every=5.0, clock=clock) for read in (first, second))
    caller = asyncio.create_task(probes[0].refresh())
    await settle()

    assert caller.done()
    assert "own read" in str(caller.exception())
    assert clock.pending_timers == 0
    assert other_tasks() == set()


async def test_a_task_left_by_a_finished_read_may_refresh(clock: ManualClock) -> None:
    release, gate = asyncio.Event(), asyncio.Event()
    followers: list[asyncio.Task[None]] = []
    probes: list[Probe[int]] = []
    calls = 0

    async def follow_up() -> None:
        await release.wait()
        await probes[0].refresh()

    async def read() -> int:
        nonlocal calls
        calls += 1
        if calls == 1:
            followers.append(asyncio.create_task(follow_up()))
        else:
            await gate.wait()
        return calls

    probe = Probe(read, every=5.0, clock=clock)
    probes.append(probe)
    await probe.refresh()
    second = asyncio.create_task(probe.refresh())
    await settle()

    release.set()  # joins the second read, which its own first read does not block
    await settle()
    gate.set()
    await asyncio.gather(second, followers[0])

    assert calls == 2


# The page's warning: such a read cannot be stopped, but it does not keep the
# other probes of its scheduler open.
async def test_a_read_that_swallows_cancellation_does_not_keep_other_probes_open(
    clock: ManualClock,
) -> None:
    give_up = asyncio.Event()

    async def deaf() -> int:
        while not give_up.is_set():
            with contextlib.suppress(asyncio.CancelledError):
                await give_up.wait()
        return 1

    scheduler = ProbeScheduler(clock=clock)
    stuck = Probe(deaf, every=5.0, scheduler=scheduler)
    healthy = Probe(Reader(), every=5.0, scheduler=scheduler)
    await stuck.__aenter__()
    await healthy.__aenter__()
    await settle()

    closing = asyncio.create_task(scheduler.aclose())
    await settle()
    assert not closing.done()

    await healthy.aclose()
    with pytest.raises(ControllerClosedError):
        await healthy.refresh()
    assert clock.pending_timers == 0

    give_up.set()
    await closing
    await stuck.aclose()
    assert other_tasks() == set()
