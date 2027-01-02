"""`GroupConfig(..., adaptive=)`: every dynamic group adapts on its own, under its own limit."""

import asyncio

import pytest
from _adaptive_controller_helpers import RefusedError, Script, backing_off, classify, refuse
from _dynamic_helpers import TTL, build

from limitful import (
    DynamicGroupController,
    FixedWindow,
    GroupConfig,
    LimitfulWarning,
    RateControllerSnapshot,
    ThroughputControllerSnapshot,
    TokenBucket,
)
from limitful.testing import ManualClock, settle


def _adaptive_rate(key: str) -> GroupConfig:
    return GroupConfig.rate(4, max_queued=10, adaptive=backing_off(), classify=classify)


def _limit(controller: DynamicGroupController, key: str) -> int:
    snapshot = controller.group_snapshot(key)
    assert isinstance(snapshot, RateControllerSnapshot)
    return snapshot.effective_concurrency


# DGC-032: adaptive capacity is each group's own, and its limit is the ceiling.
async def test_pressure_on_one_group_leaves_the_others_alone(clock: ManualClock) -> None:
    gate = asyncio.Event()
    running = peak = 0

    async def job() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        try:
            await gate.wait()
        finally:
            running -= 1

    async with build(_adaptive_rate, clock=clock) as controller:
        held = [
            asyncio.create_task(controller.run(gate.wait, group=key)) for key in ("slow", "fine")
        ]
        await settle()
        with pytest.raises(RefusedError):
            await controller.run(refuse, "throttled", group="slow")
        await clock.advance(1.0)
        assert (_limit(controller, "slow"), _limit(controller, "fine")) == (2, 4)
        jobs = [asyncio.create_task(controller.run(job, group="slow")) for _ in range(5)]
        await settle()
        assert peak == 1  # one of the two slots is held
        gate.set()
        await asyncio.gather(*held, *jobs)


async def test_the_policy_warnings_are_reported_when_a_group_is_made(clock: ManualClock) -> None:
    def configure(key: str) -> GroupConfig:
        return GroupConfig.rate(2, max_queued=10, adaptive=backing_off(nominal=8))

    async with build(configure, clock=clock) as controller:
        with pytest.warns(LimitfulWarning):
            await controller.run(asyncio.sleep, 0, group="a")
        assert _limit(controller, "a") == 2


async def test_an_evicted_group_leaves_no_timer(clock: ManualClock) -> None:
    script = Script()

    def configure(key: str) -> GroupConfig:
        # The first sample would come long after the group has expired.
        return GroupConfig.rate(2, max_queued=10, adaptive=script.policy(every=TTL * 100))

    async with build(configure, clock=clock) as controller:
        await controller.run(asyncio.sleep, 0, group="a")
        await clock.advance(TTL)
        await settle()
        assert controller.snapshot().active_groups == 0
        assert clock.pending_timers == 0
    assert script.samples == []


async def test_closing_while_a_group_is_sampled_leaves_no_timer(clock: ManualClock) -> None:
    gate = asyncio.Event()
    controller = build(_adaptive_rate, clock=clock)
    held = asyncio.create_task(controller.run(gate.wait, group="a"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()
    gate.set()
    await asyncio.gather(held, closing)
    await settle()
    assert clock.pending_timers == 0


# DGC-032: a throughput group adapts its rate.
async def test_a_throughput_group_adapts_its_rate(clock: ManualClock) -> None:
    def configure(key: str) -> GroupConfig:
        return GroupConfig.throughput(
            4,
            10.0,
            strategy=FixedWindow(),
            max_queued=10,
            adaptive=backing_off(),
            classify=classify,
        )

    async with build(configure, clock=clock) as controller:
        gate = asyncio.Event()
        held = asyncio.create_task(controller.run(gate.wait, group="a"))
        await settle()
        with pytest.raises(RefusedError):
            await controller.run(refuse, "overloaded", group="a")
        await clock.advance(1.0)
        snapshot = controller.group_snapshot("a")
        assert isinstance(snapshot, ThroughputControllerSnapshot)
        assert snapshot.effective_limit == 2
        gate.set()
        await held


def test_something_that_is_not_a_policy_is_refused_by_the_config() -> None:
    with pytest.raises(TypeError, match="adaptive"):
        GroupConfig.rate(2, max_queued=10, adaptive=object())  # type: ignore[arg-type]  # the point


# A bucket that adapts may refill at one credit per period, so the group is kept that long:
# evicted on the configured rate, a returning key would get a full bucket early.
async def test_an_adaptive_token_bucket_group_is_kept_for_its_slowest_refill(
    clock: ManualClock,
) -> None:
    def configure(key: str) -> GroupConfig:
        return GroupConfig.throughput(
            4,
            10.0,
            strategy=TokenBucket(capacity=4),
            max_queued=10,
            adaptive=backing_off(),
            classify=classify,
        )

    async with build(configure, clock=clock) as controller:
        await controller.run(asyncio.sleep, 0, group="a", cost=4)
        await clock.advance(39.999)  # long past the TTL and the refill at the configured rate
        assert controller.snapshot().active_groups == 1
        await clock.advance(0.001)
        await settle()
        assert controller.snapshot().active_groups == 0
        assert clock.pending_timers == 0
