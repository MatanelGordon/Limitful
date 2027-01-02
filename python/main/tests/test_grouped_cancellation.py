"""Cancelling a caller at every loop turn, from every public await, leaks nothing."""

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any

import pytest
from _core_helpers import clean_loop, finished, spawn  # noqa: F401
from _grouped_helpers import GroupBench

from limitful import Group, GroupedRateController, Wait
from limitful.testing import EventRecorder, ManualClock, settle

TICKS = range(8)
GROUPS = {
    "a": Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=2), queue_wait_timeout=50),
    "b": Group(concurrency=2, max_queued=5, execution_timeout=80),
}
# The state once the five jobs below are submitted: "a1" and "b1" run, "a2" is queued behind
# its group, "a3" waits for a place, "b2" is queued behind the ceiling.
NAMES = ("a1", "a2", "a3", "b1", "b2")
ORDER = ("a1", "b1", "a2", "a3", "b2")


def _grouped(clock: ManualClock) -> GroupedRateController:
    return GroupedRateController(groups=GROUPS, global_concurrency=2, clock=clock)


async def _fill(
    limits: GroupedRateController, bench: GroupBench, *, wrapped: bool
) -> "dict[str, asyncio.Task[str]]":
    routed = limits.wrap(bench.job, group_by=lambda name: name[0])
    calls: dict[str, asyncio.Task[str]] = {}
    for name in ORDER:
        calls[name] = spawn(
            routed(name) if wrapped else limits.run(bench.job, name, group=name[0], id=name)
        )
        await settle()
    return calls


async def _assert_nothing_leaked(
    limits: GroupedRateController, bench: GroupBench, clock: ManualClock
) -> None:
    await settle()
    snapshot = limits.snapshot()
    assert snapshot.in_flight == 0
    for group in snapshot.groups.values():
        assert (group.in_flight, group.queued, group.waiting_for_queue) == (0, 0, 0)
    assert clock.pending_timers == 0
    # Every slot is back: each group can be filled to its limit again.
    for name, declared in GROUPS.items():
        probes = [f"{name}-probe{n}" for n in range(declared.concurrency)]
        tasks = [spawn(limits.run(bench.stubborn, p, group=name)) for p in probes[:]]
        await settle()
        assert limits.snapshot().groups[name].in_flight == declared.concurrency
        for task in tasks:
            task.cancel()
        bench.release(*probes)
        await asyncio.gather(*tasks, return_exceptions=True)
        await settle()


@pytest.mark.parametrize("wrapped", [False, True], ids=["run", "wrap"])
@pytest.mark.parametrize("target", NAMES)
@pytest.mark.parametrize("released", ["a1", "b1"])
async def test_cancel_one_caller_at_every_turn_after_a_release(
    wrapped: bool, target: str, released: str
) -> None:
    for ticks in TICKS:
        clock, bench, events = ManualClock(), GroupBench(), EventRecorder()
        async with _grouped(clock) as limits:
            limits.subscribe(events)
            calls = await _fill(limits, bench, wrapped=wrapped)
            bench.release(released)
            for _ in range(ticks):
                await asyncio.sleep(0)
            calls[target].cancel()
            bench.release_all()
            results = await asyncio.gather(*calls.values(), return_exceptions=True)
            for name, result in zip(calls, results, strict=True):
                if name == target:
                    assert isinstance(result, asyncio.CancelledError) or result == name
                else:
                    assert result == name
            ids = [event.job_id for event in finished(events.events)]
            assert len(ids) == len(set(ids)) == len(NAMES)  # each job ended exactly once
            await _assert_nothing_leaked(limits, bench, clock)
        assert bench.group_peak["a"] <= 1 and bench.group_peak["b"] <= 2 and bench.peak <= 2


@pytest.mark.parametrize("targets", [NAMES, ("a2", "a3"), ("a1", "b1"), ("b1", "b2")])
async def test_cancel_several_callers_at_once(targets: tuple[str, ...]) -> None:
    clock, bench = ManualClock(), GroupBench()
    async with _grouped(clock) as limits:
        calls = await _fill(limits, bench, wrapped=False)
        for name in targets:
            calls[name].cancel()
        bench.release_all()
        results = await asyncio.gather(*calls.values(), return_exceptions=True)
        for name, result in zip(calls, results, strict=True):
            assert isinstance(result, asyncio.CancelledError) if name in targets else result == name
        await _assert_nothing_leaked(limits, bench, clock)


# A cancelled job that takes its time to unwind keeps both of its slots until it ends.
async def test_a_stubborn_cancelled_job_keeps_its_group_and_global_slot() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with GroupedRateController(groups=groups, global_concurrency=1) as limits:
        first = spawn(limits.run(bench.stubborn, "a1", group="a"))
        await settle()
        second = spawn(limits.run(bench.job, "b1", group="b"))
        third = spawn(limits.run(bench.job, "a2", group="a"))
        await settle()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first  # before the job has unwound
        await settle()
        assert bench.started == ["a1"]
        assert limits.snapshot().in_flight == 1
        assert not limits.can_start_now("b")
        bench.release_all()
        assert list(await asyncio.gather(second, third)) == ["b1", "a2"]


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancelling_aclose_at_any_turn_does_not_stop_the_shutdown(
    mode: str, ticks: int
) -> None:
    clock, bench = ManualClock(), GroupBench()
    limits = _grouped(clock)
    calls = await _fill(limits, bench, wrapped=False)
    closing = asyncio.create_task(limits.aclose(mode=mode))  # type: ignore[arg-type]
    for _ in range(ticks):
        await asyncio.sleep(0)
    still_waiting = closing.cancel()  # False once the shutdown has already finished
    bench.release_all()
    if still_waiting:
        with pytest.raises(asyncio.CancelledError):
            await closing
    await limits.aclose()
    await asyncio.gather(*calls.values(), return_exceptions=True)
    await settle()
    snapshot = limits.snapshot()
    assert snapshot.in_flight == 0
    assert {g.state for g in snapshot.groups.values()} == {"closed"}
    assert clock.pending_timers == 0


def _enter_and_wait(limits: GroupedRateController) -> Callable[[], Coroutine[Any, Any, None]]:
    async def inside() -> None:
        async with limits:
            await asyncio.Event().wait()

    return inside


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancelling_the_task_that_holds_the_block_closes_every_group(ticks: int) -> None:
    clock, bench = ManualClock(), GroupBench()
    limits = _grouped(clock)
    owner = asyncio.create_task(_enter_and_wait(limits)())
    for _ in range(ticks):
        await asyncio.sleep(0)
    calls = [spawn(limits.run(bench.job, name, group=name[0])) for name in ("a1", "b1")]
    owner.cancel()
    bench.release_all()
    with pytest.raises(asyncio.CancelledError):
        await owner
    await asyncio.gather(*calls, return_exceptions=True)
    await limits.aclose()
    assert limits.snapshot().in_flight == 0


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancelling_during_the_blocks_exit_still_finishes_the_shutdown(ticks: int) -> None:
    clock, bench = ManualClock(), GroupBench()
    limits = _grouped(clock)
    calls: list[asyncio.Task[str]] = []

    async def owner() -> None:
        async with limits:
            calls.extend(spawn(limits.run(bench.job, n, group=n[0])) for n in ("a1", "b1"))
            await settle()

    task = asyncio.create_task(owner())
    await settle()
    for _ in range(ticks):
        await asyncio.sleep(0)
    task.cancel()  # it is draining: the jobs are still running
    await settle()
    bench.release_all()
    with pytest.raises(asyncio.CancelledError):
        await task
    await limits.aclose()
    assert list(await asyncio.gather(*calls)) == ["a1", "b1"]
    assert limits.snapshot().in_flight == 0
