"""`GroupConfig.throughput` groups in a `DynamicGroupController`."""

import asyncio

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _dynamic_helpers import TTL

from limitful import (
    CreditsSpent,
    DynamicGroupController,
    GroupConfig,
    InvalidJobOptionsError,
    RateControllerSnapshot,
    RefillQuota,
    SlidingWindow,
    ThroughputControllerSnapshot,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _configure(key: str) -> GroupConfig:
    if key.startswith("rate"):
        return GroupConfig.rate(1, max_queued=8)
    quota = None
    if key.startswith("quota"):  # no credit for an hour
        quota = RefillQuota(capacity=5, initial_credits=0, credits=1, every=3600.0)
    return GroupConfig.throughput(2, 1.0, strategy=SlidingWindow(), max_queued=8, quota=quota)


def _controller(clock: ManualClock, ceiling: int | None = None) -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=_configure,
        idle_time_to_live=TTL,
        max_active_groups=4,
        global_concurrency=ceiling,
        clock=clock,
    )


async def test_a_throughput_group_limits_starts_per_period_and_spends_cost(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = _controller(clock)
    controller.subscribe(recorder)
    started: list[tuple[str, float]] = []

    async def job(name: str) -> None:
        started.append((name, clock.now()))

    tasks = [asyncio.create_task(controller.run(job, n, group="a")) for n in "xyz"]
    other = asyncio.create_task(controller.run(job, "o", group="b", cost=2))
    await settle()
    assert started == [("x", 0.0), ("y", 0.0), ("o", 0.0)]
    await clock.advance(0.999)
    assert len(started) == 3
    await clock.advance(0.001)
    await asyncio.gather(*tasks, other)
    assert started[-1] == ("z", 1.0)
    assert sorted(event.cost for event in recorder.of_type(CreditsSpent)) == [1, 1, 1, 2]
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_the_global_ceiling_still_applies_and_a_blocked_job_spends_nothing(
    clock: ManualClock,
) -> None:
    controller = _controller(clock, ceiling=1)
    gate = asyncio.Event()

    async def hold() -> None:
        await gate.wait()

    first = asyncio.create_task(controller.run(hold, group="a"))
    second = asyncio.create_task(controller.run(hold, group="b"))
    await settle()
    waiting = controller.group_snapshot("b")
    assert isinstance(waiting, ThroughputControllerSnapshot)
    assert (waiting.in_flight, waiting.queued, waiting.available_credits) == (0, 1, 2)
    assert not controller.can_start_now("c")
    gate.set()
    await asyncio.gather(first, second)
    await controller.aclose()


async def test_snapshots_queries_and_slot_of_a_throughput_group(clock: ManualClock) -> None:
    controller = _controller(clock)
    async with controller.slot(group="a", cost=2):
        pass
    async with controller.slot(group="rate-1"):
        pass
    metered = controller.group_snapshot("a")
    assert isinstance(metered, ThroughputControllerSnapshot)
    assert (metered.limit, metered.per, metered.available_credits) == (2, 1.0, 0)
    assert isinstance(controller.group_snapshot("rate-1"), RateControllerSnapshot)
    totals = controller.snapshot()
    assert (totals.rate_groups, totals.throughput_groups) == (1, 1)
    assert totals.aggregate_exposure == "unbounded"
    assert not controller.can_start_now("a")
    estimate = controller.estimated_start_at("a")
    assert estimate is not None and (estimate.at, estimate.basis) == (1.0, "computed")
    assert controller.estimated_start_at("rate-1") is None
    assert controller.estimated_start_at("never-seen") is None
    for query in (controller.can_start_now, controller.estimated_start_at):
        with pytest.raises(InvalidJobOptionsError):
            query("a", cost=3)
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_an_impossible_cost_is_refused_and_the_group_still_expires(
    clock: ManualClock,
) -> None:
    controller = _controller(clock)

    async def job() -> None:
        pytest.fail("never runs")

    with pytest.raises(InvalidJobOptionsError):
        await controller.run(job, group="a", cost=3)
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_eviction_waits_for_queued_work_then_forgets_the_spend(
    clock: ManualClock,
) -> None:
    controller = _controller(clock)
    gate = asyncio.Event()

    async def hold() -> None:
        await gate.wait()

    async def job() -> None:
        return None

    running = asyncio.create_task(controller.run(hold, group="a"))
    await clock.advance(TTL * 2)
    assert controller.snapshot().active_groups == 1
    gate.set()
    await running
    await controller.run(job, group="a", cost=2)
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    assert controller.snapshot().totals.succeeded == 2
    assert controller.can_start_now("a")
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_cancel_pending_shutdown_leaves_no_timer_behind(clock: ManualClock) -> None:
    controller = _controller(clock)

    async def job() -> None:
        return None

    queued = asyncio.create_task(controller.run(job, group="quota"))
    await settle()
    await controller.aclose(mode="cancel-pending")
    with pytest.raises(Exception, match="."):
        await queued
    assert clock.pending_timers == 0
