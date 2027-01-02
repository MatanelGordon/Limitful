"""A loose scope's share: never more than the shared limit on a healthy backend."""

import asyncio

from _coordination_helpers import FakeScope
from _redis_helpers import healthcheck
from _throughput_controller_helpers import Starts

from limitful import SlidingWindow, ThroughputController
from limitful.redis import LooseRedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle


def _controller(scope: object, limit: int, per: float, clock: ManualClock) -> ThroughputController:
    return ThroughputController(
        limit,
        per,
        strategy=SlidingWindow(),
        synchronization=scope,  # type: ignore[arg-type]  # a scope by shape
        clock=clock,
    )


# SP-027: with more live instances than the limit, the shared rate still holds.
async def test_more_instances_than_the_limit_do_not_exceed_it(clock: ManualClock) -> None:
    server = FakeRedisAdapter(clock=clock)
    healths = [healthcheck(server, clock, instance_id=name) for name in "abcde"]
    for health in healths:
        await health.__aenter__()
    await clock.advance(10.0)  # everyone sees everyone
    syncs = [LooseRedisSynchronization(healthcheck=health, clock=clock) for health in healths]
    for sync in syncs:
        await sync.__aenter__()
    controllers = [_controller(sync.scope("api"), 2, 60.0, clock) for sync in syncs]
    starts = Starts(clock)
    tasks = [
        asyncio.create_task(controller.run(starts.job, name))
        for controller, name in zip(controllers, "abcde", strict=True)
    ]
    await settle()
    assert sorted(starts.names) == ["a", "b"]
    assert [c.snapshot().synchronization.local_share for c in controllers] == [1, 1, 0, 0, 0]
    assert not controllers[2].can_start_now()
    assert controllers[2].estimated_start_at() is None
    await clock.advance(300.0)
    assert sorted(starts.names) == ["a", "b"]
    for controller in controllers:
        await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
    for one in (*syncs, *healths):
        await one.aclose()
    assert clock.pending_timers == 0


# A scope that reports only a count: one job at a time, with the period stretched.
async def test_without_a_reported_share_the_period_is_stretched(clock: ManualClock) -> None:
    scope = FakeScope(mode="loose", live=5)
    starts = Starts(clock)
    async with _controller(scope, 2, 60.0, clock) as controller:
        tasks = [asyncio.create_task(controller.run(starts.job, name)) for name in "abc"]
        await settle()
        estimate = controller.estimated_start_at()
        assert estimate is not None and estimate.at == 450.0
        await clock.advance(300.0)
        await asyncio.gather(*tasks)
    assert starts.times == [0.0, 150.0, 300.0]
    assert clock.pending_timers == 0


async def test_a_smaller_fleet_ends_the_stretched_wait(clock: ManualClock) -> None:
    scope = FakeScope(mode="loose", live=5)
    starts = Starts(clock)
    async with _controller(scope, 2, 60.0, clock) as controller:
        tasks = [asyncio.create_task(controller.run(starts.job, name)) for name in "ab"]
        await clock.advance(60.0)
        scope.live = 1
        scope.signal()
        await clock.advance(1.0)
        await asyncio.gather(*tasks)
    assert starts.times == [0.0, 60.0]


# A cost above the share starts on an empty window, then waits that cost's worth.
async def test_a_cost_above_the_share_keeps_the_rate(clock: ManualClock) -> None:
    scope = FakeScope(mode="loose", live=5)  # a share of 2 out of 10
    starts = Starts(clock)
    async with _controller(scope, 10, 60.0, clock) as controller:
        tasks = [asyncio.create_task(controller.run(starts.job, name, cost=3)) for name in "abc"]
        await clock.advance(180.0)
        await asyncio.gather(*tasks)
    assert starts.times == [0.0, 90.0, 180.0]
