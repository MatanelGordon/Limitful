"""User code that submits back to the controller, and what comes first at shutdown."""

import asyncio
import sys
from collections.abc import AsyncIterator

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, build, noop

from limitful import (
    GroupCapacityReachedError,
    GroupConfig,
    JobCancelledError,
    JobFinished,
    JobRejected,
    LimitfulEvent,
    StateChanged,
)
from limitful.testing import EventRecorder, ManualClock, settle

FACTORIES = ["default"] + (["eager"] if sys.version_info >= (3, 12) else [])


@pytest.fixture(params=FACTORIES)
async def factory(request: pytest.FixtureRequest) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    if request.param == "eager":
        loop.set_task_factory(asyncio.eager_task_factory)  # type: ignore[attr-defined]  # 3.12+
    yield str(request.param)
    loop.set_task_factory(None)


async def test_configure_group_may_submit_to_another_group(factory: str) -> None:
    nested: list[asyncio.Task[str]] = []

    def configure(key: str) -> GroupConfig:
        if key == "outer":
            nested.append(asyncio.create_task(controller.run(noop, group="inner")))
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure, max_active_groups=2)

    assert await controller.run(noop, group="outer") == "done"
    assert await nested[0] == "done"
    assert controller.snapshot().active_groups == 2
    await controller.aclose()


async def test_the_group_being_configured_counts_against_the_cap(factory: str) -> None:
    nested: list[asyncio.Task[str]] = []

    def configure(key: str) -> GroupConfig:
        if key == "outer":
            nested.append(asyncio.create_task(controller.run(noop, group="inner")))
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure, max_active_groups=1)

    assert await controller.run(noop, group="outer") == "done"
    with pytest.raises(GroupCapacityReachedError):
        await nested[0]
    assert controller.snapshot().active_groups == 1
    await controller.aclose()


async def test_configure_group_submitting_to_its_own_group_never_makes_two(
    factory: str, clock: ManualClock
) -> None:
    nested: list[asyncio.Task[str]] = []

    def configure(key: str) -> GroupConfig:
        if not nested:
            nested.append(asyncio.create_task(controller.run(noop, group=key)))
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure, clock=clock)

    assert await controller.run(noop, group="acme") == "done"
    if factory == "eager":  # the nested call ran inside `configure_group`
        with pytest.raises(RuntimeError, match="the group it is configuring"):
            await nested[0]
    else:
        assert await nested[0] == "done"
    assert controller.snapshot().active_groups == 1
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


async def test_a_listener_may_submit_to_the_group_that_is_starting(
    factory: str, clock: ManualClock
) -> None:
    bench = Bench()
    nested: list[asyncio.Task[str]] = []
    controller = build(clock=clock)

    def listen(event: LimitfulEvent) -> None:
        if not nested:
            nested.append(asyncio.create_task(controller.run(bench.job, "n", group="acme")))

    controller.subscribe(listen)
    outer = spawn(controller.run(bench.job, "o", group="acme"))
    await settle()
    bench.release_all()

    assert sorted([await outer, await nested[0]]) == ["n", "o"]
    assert bench.peak == 1
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


# D-122 with D-248: a cancelled caller has left, but its work still holds the group.
async def test_work_of_a_cancelled_caller_keeps_its_group(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(clock=clock, max_active_groups=1)
    caller = spawn(controller.run(bench.stubborn, "a", group="acme"))
    await settle()
    caller.cancel()
    await settle()
    assert caller.cancelled()

    await clock.advance(10 * TTL)
    assert controller.group_snapshot("acme") is not None
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="next")

    bench.release("a")
    await settle()
    await clock.advance(TTL - 0.001)
    assert controller.group_snapshot("acme") is not None
    await clock.advance(0.001)
    assert await controller.run(noop, group="next") == "done"
    await controller.aclose()


async def test_state_changed_comes_before_what_the_shutdown_causes(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(clock=clock, graceful_shutdown_period=1.0)
    tasks = [spawn(controller.run(bench.job, f"{g}{n}", group=g)) for g in "ab" for n in (1, 2)]
    await settle()
    controller.subscribe(recorder)

    closing = asyncio.create_task(controller.aclose())
    await settle()
    assert [type(e) for e in recorder.events] == [StateChanged]
    await clock.advance(1.0)  # the period ends: a drain becomes cancel-pending
    await closing
    with pytest.raises(Exception, match="closed"):
        await controller.run(noop, group="a")

    kinds = [
        e.current if isinstance(e, StateChanged) else type(e).__name__ for e in recorder.events
    ]
    assert kinds[:2] == ["draining", "cancelling"]
    assert kinds[-2:] == ["closed", "JobRejected"]
    assert [e.outcome for e in recorder.of_type(JobFinished)] == ["cancelled"] * 4
    assert [e.reason for e in recorder.of_type(JobRejected)] == ["controller-closed"]
    assert all(isinstance(task.exception(), JobCancelledError) for task in tasks)


async def test_an_estimate_for_an_unknown_group_configures_nothing() -> None:
    asked: list[str] = []

    def configure(key: str) -> GroupConfig:
        asked.append(key)
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure)

    assert controller.estimated_start_at("acme") is None
    assert controller.estimated_start_at("acme", cost=1) is None
    assert controller.can_start_now("acme", cost=1)
    assert controller.group_snapshot("acme") is None
    assert asked == []
    await controller.aclose()


# DGC-004, DGC-018: each group keeps its own limit under the ceiling they share.
async def test_group_limits_and_the_ceiling_hold_together() -> None:
    running: dict[str, int] = {}
    peaks: dict[str, int] = {}
    total_peak = 0

    async def work(group: str) -> None:
        nonlocal total_peak
        running[group] = running.get(group, 0) + 1
        peaks[group] = max(peaks.get(group, 0), running[group])
        total_peak = max(total_peak, sum(running.values()))
        try:
            await asyncio.sleep(0)
        finally:
            running[group] -= 1

    controller = build(
        lambda key: GroupConfig.rate(1 if key == "a" else 2, max_queued=20),
        global_concurrency=3,
    )

    await asyncio.gather(
        *(controller.run(work, g, group=g) for g in "a" * 10 + "b" * 10 + "c" * 10)
    )

    assert (peaks["a"], peaks["b"], peaks["c"], total_peak) == (1, 2, 2, 3)
    await controller.aclose()
