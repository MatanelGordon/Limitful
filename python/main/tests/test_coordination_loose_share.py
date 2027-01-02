"""A loose scope's share: never more than the shared limit on a healthy backend."""

import asyncio
import json

import pytest
from _coordination_helpers import FakeScope
from _redis_helpers import Link, healthcheck
from _throughput_controller_helpers import Starts

from limitful import FixedWindow, RateController, SlidingWindow, ThroughputController
from limitful._resource import CloseMode
from limitful.redis import LooseRedisSynchronization, Outage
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


async def _late_joiner(
    clock: ManualClock, *, outage: Outage | None = None, stalled: bool = False
) -> tuple[int, int]:
    """100 jobs on a fifth instance that never entered its provider: starts, then after 0.5 s."""
    server = FakeRedisAdapter(clock=clock)
    others = [healthcheck(server, clock, instance_id=name) for name in "abcd"]
    for health in others:
        await health.__aenter__()
    await clock.advance(10.0)
    link = Link(server, clock=clock)
    if stalled:
        link.stalled = {"heartbeat"}
    health = healthcheck(link, clock, instance_id="e")
    sync = LooseRedisSynchronization(healthcheck=health, outage=outage, clock=clock)
    controller = _controller(sync.scope("api"), 100, 60.0, clock)
    assert not controller.can_start_now()  # nothing is known yet
    assert controller.estimated_start_at() is None
    starts = Starts(clock)
    tasks = [asyncio.create_task(controller.run(starts.job, "x")) for _ in range(100)]
    await settle()
    first = len(starts.log)
    await clock.advance(0.5)
    then = len(starts.log)
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
    await sync.aclose()
    for one in (health, *others):
        await one.aclose()
    return first, then


# SP-027: an instance that has not learned the count yet does not take the whole rate.
async def test_an_unentered_provider_waits_for_the_count(clock: ManualClock) -> None:
    assert await _late_joiner(clock) == (20, 20)


# SP-019: the wait is bounded, and an instance that learns nothing runs on (D-199).
async def test_the_wait_for_the_count_is_bounded(clock: ManualClock) -> None:
    assert await _late_joiner(clock, stalled=True) == (0, 100)


async def test_a_blind_start_takes_the_startup_share(clock: ManualClock) -> None:
    outage = Outage(startup_local_share=1)
    assert await _late_joiner(clock, outage=outage, stalled=True) == (0, 1)


# SP-019: the configured startup share holds for a rate too.
async def test_a_start_during_an_outage_takes_the_startup_share(clock: ManualClock) -> None:
    link = Link(FakeRedisAdapter(clock=clock), clock=clock)
    link.down()
    health = healthcheck(link, clock, instance_id="late")
    sync = LooseRedisSynchronization(
        healthcheck=health, outage=Outage(startup_local_share=1), clock=clock
    )
    await health.__aenter__()
    await sync.__aenter__()
    controller = _controller(sync.scope("api"), 10, 60.0, clock)
    starts = Starts(clock)
    tasks = [asyncio.create_task(controller.run(starts.job, "x")) for _ in range(10)]
    await settle()
    assert len(starts.log) == 1
    assert controller.snapshot().synchronization.local_share == 1
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
    await sync.aclose()
    await health.aclose()


async def test_a_share_raised_during_the_backoff_starts_the_queue(clock: ManualClock) -> None:
    scope = FakeScope(mode="loose", live=2)
    starts = Starts(clock)
    async with _controller(scope, 4, 3600.0, clock) as controller:
        tasks = [asyncio.create_task(controller.run(starts.job, name)) for name in "abc"]
        await settle()
        scope.signal()  # the same count: the watcher backs off
        await settle()
        scope.live = 1
        scope.signal()  # the change comes during the back-off
        await clock.advance(60.0)
        assert starts.names == ["a", "b", "c"]
        await asyncio.gather(*tasks)


# A query takes the new share without starting anything: the watcher must still start it.
@pytest.mark.parametrize("query", [None, "snapshot", "can_start_now", "estimated_start_at"])
async def test_a_query_during_the_backoff_does_not_strand_the_queue(
    clock: ManualClock, query: str | None
) -> None:
    class Split(FakeScope):
        own = 0

        def local_share(self, limit: int) -> int:
            return self.own

    scope = Split(mode="loose", live=2)
    starts = Starts(clock)
    controller = _controller(scope, 10, 60.0, clock)
    task = asyncio.create_task(controller.run(starts.job, "a"))
    try:
        await settle()
        scope.signal()  # changes nothing: the watcher backs off
        await settle()
        scope.own, scope.live = 5, 1  # the peer leaves during the back-off
        scope.signal()
        if query is not None:
            getattr(controller, query)()  # a metrics scrape, say
            assert starts.names == []  # no job starts inside a query
        await clock.advance(60.0)
        assert starts.names == ["a"]
    finally:
        await controller.aclose(mode="cancel-pending")
        await asyncio.gather(task, return_exceptions=True)


# SP-027: the snapshot says when this instance has no share at all.
async def test_a_rate_controller_reports_a_share_of_zero(clock: ManualClock) -> None:
    server = FakeRedisAdapter(clock=clock)
    healths = [healthcheck(server, clock, instance_id=name) for name in "abc"]
    for health in healths:
        await health.__aenter__()
    await clock.advance(10.0)
    sync = LooseRedisSynchronization(healthcheck=healths[2], clock=clock)  # the third of three
    await sync.__aenter__()
    controller = RateController(2, synchronization=sync.scope("x"), clock=clock)
    starts = Starts(clock)
    task = asyncio.create_task(controller.run(starts.job, "a"))
    await clock.advance(60.0)
    assert starts.log == []
    assert controller.snapshot().synchronization.local_share == 0
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(task, return_exceptions=True)
    await sync.aclose()
    for health in healths:
        await health.aclose()


# SP-019: an answer that cannot be decoded is an outage, not the caller's failure.
@pytest.mark.parametrize(
    "error",
    [
        json.JSONDecodeError("proxy sent HTML", "<html>", 0),
        UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"),
    ],
)
async def test_a_decode_error_from_claim_is_an_outage(clock: ManualClock, error: Exception) -> None:
    scope = FakeScope()
    scope.answers = [error]
    starts = Starts(clock)
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        assert await controller.run(starts.job, "a") == "a"


# SP-027: a second controller on one scope would take the whole share again.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_a_second_controller_on_one_scope_is_refused_until_the_first_has_closed(
    clock: ManualClock, mode: CloseMode
) -> None:
    server = FakeRedisAdapter(clock=clock)
    async with healthcheck(server, clock, instance_id="one") as health:
        sync = LooseRedisSynchronization(healthcheck=health, clock=clock)
        async with sync:
            first = _controller(sync.scope("api"), 10, 60.0, clock)
            with pytest.raises(ValueError, match="already has an open ThroughputController"):
                _controller(sync.scope("api"), 10, 60.0, clock)  # one name, one object
            _controller(sync.scope("other"), 10, 60.0, clock)  # another limit
            starts = Starts(clock)
            tasks = [asyncio.create_task(first.run(starts.job, "x")) for _ in range(11)]
            await settle()
            closing = asyncio.create_task(first.aclose(mode=mode))
            await settle()
            if mode == "drain":  # still starting work at the full share
                with pytest.raises(ValueError, match="already has an open"):
                    _controller(sync.scope("api"), 10, 60.0, clock)
                await clock.advance(60.0)
            await closing
            await asyncio.gather(*tasks, return_exceptions=True)
            _controller(sync.scope("api"), 10, 60.0, clock)


async def test_a_failed_construction_leaves_the_scope_free(clock: ManualClock) -> None:
    scope = FakeScope(mode="loose")
    with pytest.raises(ValueError, match="limit"):
        _controller(scope, 0, 60.0, clock)
    async with _controller(scope, 1, 60.0, clock):
        pass


# update() stages a fixed window's limit: the share is of the limit in force until then.
def _windowed(scope: FakeScope, limit: int, clock: ManualClock) -> ThroughputController:
    return ThroughputController(
        limit, 60.0, strategy=FixedWindow(), synchronization=scope, clock=clock
    )


async def test_a_raised_limit_waits_for_the_window_boundary(clock: ManualClock) -> None:
    controller = _windowed(FakeScope(mode="loose", live=2), 10, clock)
    starts = Starts(clock)
    tasks = [asyncio.create_task(controller.run(starts.job, "x")) for _ in range(60)]
    try:
        await settle()
        await controller.update(limit=100)
        await settle()
        assert len(starts.log) == 5
        assert controller.snapshot().effective_limit == 5
        await clock.advance(60.0)
        assert len(starts.log) == 55
        assert controller.snapshot().effective_limit == 50
    finally:
        await controller.aclose(mode="cancel-pending")
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_a_snapshot_after_the_boundary_has_the_new_share(clock: ManualClock) -> None:
    async with _windowed(FakeScope(mode="loose", live=2), 10, clock) as controller:
        await controller.update(limit=100)
        await clock.advance(60.0)
        assert controller.snapshot().synchronization.local_share == 50


# With no share of the limit in force, only the boundary can start the queued job.
async def test_a_share_that_begins_at_the_boundary_starts_the_queue(clock: ManualClock) -> None:
    class Second(FakeScope):  # the second of two instances, split by rank
        def local_share(self, limit: int) -> int:
            return limit // 2

    controller = _windowed(Second(mode="loose", live=2), 1, clock)
    starts = Starts(clock)
    task = asyncio.create_task(controller.run(starts.job, "a"))
    try:
        await settle()
        await controller.update(limit=10)
        await settle()
        assert starts.log == []
        await clock.advance(60.0)
        assert starts.times == [60.0]
    finally:
        await controller.aclose(mode="cancel-pending")
        await asyncio.gather(task, return_exceptions=True)
    assert clock.pending_timers == 0


# A caller that submits only when `can_start_now()` says so must get to start work.
async def test_can_start_now_turns_true_without_a_prior_submission(clock: ManualClock) -> None:
    server = FakeRedisAdapter(clock=clock)
    health = healthcheck(server, clock, instance_id="one")
    sync = LooseRedisSynchronization(healthcheck=health, clock=clock)  # starts on first use
    controller = _controller(sync.scope("api"), 10, 60.0, clock)
    try:
        assert not controller.can_start_now()  # nothing is known yet
        await clock.advance(1.0)
        assert controller.can_start_now()
    finally:
        await controller.aclose(mode="cancel-pending")
        await sync.aclose()
        await health.aclose()
    assert clock.pending_timers == 0
