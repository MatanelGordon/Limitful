"""The Redis synchronizers and healthcheck on the fake adapter: nothing is left behind.

A healthcheck outlives its synchronizers, and a synchronizer outlives its
controllers and scopes; neither may keep what has been closed or dropped.
"""

import asyncio
import gc
import weakref
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from _harden_leaks_helpers import TOLERANCE, alive, assert_quiet, footprint
from _redis_helpers import healthcheck, request

from limitful import (
    DynamicGroupController,
    FixedWindow,
    GrantedClaim,
    Group,
    GroupConfig,
    GroupedRateController,
    InMemorySynchronization,
    RateController,
    SlidingWindow,
    ThroughputController,
)
from limitful.redis import LooseRedisSynchronization, RedisHealthcheck, RedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle

Provider = RedisSynchronization | LooseRedisSynchronization
MAKE: "dict[str, Callable[[FakeRedisAdapter, RedisHealthcheck], Provider]]" = {
    "accurate": lambda server, health: RedisSynchronization(server, healthcheck=health),
    "loose": lambda server, health: LooseRedisSynchronization(healthcheck=health, resample_every=7),
}


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


async def _noop() -> None:
    return None


async def _finish(work: "asyncio.Future[Any]", clock: ManualClock) -> None:
    for _ in range(100):
        await settle()
        if work.done():
            break
        await clock.advance(1)
    await work


async def _use(provider: Provider, clock: ManualClock, number: int) -> "list[weakref.ref[object]]":
    """One provider's life under two controllers, with queued and cancelled jobs."""
    scope = f"tenant-{number}"
    rate = RateController(1, synchronization=provider.scope(scope), clock=clock, max_queued=5)
    gate = asyncio.Event()
    running = asyncio.create_task(rate.run(gate.wait))
    await settle()
    queued = [asyncio.create_task(rate.run(_noop)) for _ in range(3)]
    await settle()
    queued[0].cancel()
    gate.set()
    await _finish(asyncio.ensure_future(asyncio.gather(running, *queued[1:])), clock)
    await asyncio.gather(*queued, return_exceptions=True)
    grouped = GroupedRateController(
        groups={"a": Group(concurrency=1, max_queued=3)},
        global_concurrency=1,
        synchronization=provider.scope(f"g-{scope}"),
        clock=clock,
    )
    await _finish(asyncio.create_task(grouped.run(_noop, group="a")), clock)
    await _finish(asyncio.create_task(rate.aclose()), clock)
    await _finish(asyncio.create_task(grouped.aclose(mode="cancel-pending")), clock)
    return [weakref.ref(rate), weakref.ref(grouped)]


@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_a_healthcheck_keeps_no_closed_synchronizer(
    clock: ManualClock, server: FakeRedisAdapter, kind: str
) -> None:
    health = healthcheck(server, clock, instance_id="a")
    await health.__aenter__()
    refs: list[weakref.ref[object]] = []

    for number in range(30):
        provider = MAKE[kind](server, health)
        await _use(provider, clock, number)
        await _finish(asyncio.create_task(provider.aclose()), clock)
        refs.append(weakref.ref(provider))
        del provider

    assert health._membership._participants == []
    assert len(health._hub._listeners) == 0
    await settle()
    assert alive(refs) == []
    await health.aclose()
    await assert_quiet(clock)


@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_a_synchronizer_keeps_no_closed_controller(
    clock: ManualClock, server: FakeRedisAdapter, kind: str
) -> None:
    async with (
        healthcheck(server, clock, instance_id="a") as health,
        MAKE[kind](server, health) as provider,
    ):
        refs: list[weakref.ref[object]] = []
        if kind == "accurate":
            for number in range(20):
                refs += await _use(provider, clock, number)
        else:
            # A loose scope takes a throughput controller, one at a time.
            for number in range(40):
                limiter = ThroughputController(
                    10,
                    1,
                    strategy=SlidingWindow() if number % 2 else FixedWindow(),
                    synchronization=provider.scope("rate"),
                    clock=clock,
                )
                await _finish(asyncio.create_task(limiter.run(_noop)), clock)
                limiter.snapshot()
                await _finish(asyncio.create_task(limiter.aclose()), clock)
                refs.append(weakref.ref(limiter))
                del limiter

        await settle()
        assert alive(refs) == []
        gc.collect()
        assert provider.snapshot().scopes == ()

    await assert_quiet(clock)
    assert server.stored_keys() == []


@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_a_healthcheck_and_synchronizer_made_and_closed_many_times(
    clock: ManualClock, server: FakeRedisAdapter, kind: str
) -> None:
    refs: list[weakref.ref[object]] = []

    for number in range(15):
        health = healthcheck(server, clock, instance_id=f"i-{number}")
        provider = MAKE[kind](server, health)
        if number % 3 == 1:
            server.fail()
        if number % 3 == 2:
            server.stall()
        claim = asyncio.create_task(provider.scope("s").claim(request(number, 2)))
        await clock.advance(2)
        if number % 2:
            # The healthcheck goes first, as in a careless shutdown.
            await _finish(asyncio.create_task(health.aclose()), clock)
        await _finish(asyncio.create_task(provider.aclose()), clock)
        await _finish(asyncio.create_task(health.aclose()), clock)
        await asyncio.gather(claim, return_exceptions=True)
        server.recover()
        refs += [weakref.ref(health), weakref.ref(provider)]
        del health, provider, claim

    await assert_quiet(clock)
    assert alive(refs) == []


async def _stable(batch: Callable[[], Awaitable[None]], *roots: object) -> None:
    for _ in range(2):
        await batch()
    await settle()
    before = footprint(*roots)
    for _ in range(3):
        await batch()
    await settle()
    after = footprint(*roots)
    assert after - before <= TOLERANCE, (before, after)


@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_one_synchronizer_over_many_scope_names(
    clock: ManualClock, server: FakeRedisAdapter, kind: str
) -> None:
    async with (
        healthcheck(server, clock, instance_id="a") as health,
        MAKE[kind](server, health) as provider,
    ):
        numbers = iter(range(10**9))

        async def batch() -> None:
            for _ in range(100):
                name = f"tenant-{next(numbers)}"
                scope = provider.scope(name)
                held = await scope.claim(request(1, 1, scope=name))
                denied = await scope.claim(request(2, 1, scope=name))
                assert isinstance(held, GrantedClaim) and not isinstance(denied, GrantedClaim)
                waiter = asyncio.create_task(scope.wait_changed())
                await asyncio.sleep(0)
                await scope.release(held)
                await waiter
            await clock.advance(60)

        await _stable(batch, provider, health, server, clock)
        assert provider.snapshot().scopes == ()

    await assert_quiet(clock)


@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_one_scope_asked_by_many_identities(
    clock: ManualClock, server: FakeRedisAdapter, kind: str
) -> None:
    """Remembered denials are capped, so a held scope does not grow with its refusals."""
    async with (
        healthcheck(server, clock, instance_id="a") as health,
        MAKE[kind](server, health) as provider,
    ):
        scope = provider.scope("s")
        held = await scope.claim(request(0, 1))
        assert isinstance(held, GrantedClaim)
        numbers = iter(range(1, 10**9))

        async def batch() -> None:
            for _ in range(700):
                await scope.claim(request(next(numbers), 1))

        # Two batches pass the cap of 1,024 denials.
        await _stable(batch, provider, health, server, clock)
        await scope.release(held)

    await assert_quiet(clock)


@pytest.mark.parametrize("fault", ["fail", "stall"])
@pytest.mark.parametrize("kind", sorted(MAKE))
async def test_repeated_outages_leave_nothing_behind(
    clock: ManualClock, server: FakeRedisAdapter, kind: str, fault: str
) -> None:
    async with (
        healthcheck(server, clock, instance_id="a") as health,
        MAKE[kind](server, health) as provider,
    ):
        controller: RateController | ThroughputController
        if kind == "accurate":
            controller = RateController(2, synchronization=provider.scope("s"), clock=clock)
        else:
            controller = ThroughputController(
                5, 1, strategy=SlidingWindow(), synchronization=provider.scope("s"), clock=clock
            )

        async def batch() -> None:
            for _ in range(5):
                getattr(server, fault)()
                jobs = [asyncio.create_task(controller.run(_noop)) for _ in range(6)]
                cancelled = asyncio.create_task(controller.run(_noop))
                await settle()
                cancelled.cancel()
                for _ in range(12):
                    await clock.advance(5)
                server.recover()
                for _ in range(12):
                    await clock.advance(5)
                await asyncio.gather(*jobs, cancelled, return_exceptions=True)
                assert all(job.done() for job in jobs)

        await _stable(batch, controller, provider, health, server, clock)
        await _finish(asyncio.create_task(controller.aclose()), clock)

    await assert_quiet(clock)


@pytest.mark.parametrize("backend", ["memory", "redis"])
async def test_dynamic_groups_that_each_take_a_shared_scope(
    clock: ManualClock, server: FakeRedisAdapter, backend: str
) -> None:
    """Key churn where every group has its own shared scope: eviction lets go of it."""
    async with (
        healthcheck(server, clock, instance_id="a") as health,
        RedisSynchronization(server, healthcheck=health) as redis,
        InMemorySynchronization(clock=clock) as memory,
    ):
        provider = redis if backend == "redis" else memory

        def configure(key: str) -> GroupConfig:
            return GroupConfig.rate(1, max_queued=3, synchronization=provider.scope(key))

        async with DynamicGroupController(
            configure_group=configure, idle_time_to_live=1, max_active_groups=30, clock=clock
        ) as controller:
            numbers = iter(range(10**9))

            async def batch() -> None:
                for _ in range(8):
                    keys = [f"tenant-{next(numbers)}" for _ in range(20)]
                    tasks = [
                        asyncio.create_task(controller.run(_noop, group=key))
                        for key in keys
                        for _ in range(3)
                    ]
                    await settle()
                    tasks[1].cancel()
                    await _finish(
                        asyncio.ensure_future(asyncio.gather(*tasks, return_exceptions=True)), clock
                    )
                    await clock.advance(30)
                    await clock.advance(30)
                assert controller.snapshot().active_groups == 0

            await _stable(batch, controller, provider, health, server, clock)
            assert provider.snapshot().scopes == ()

    await assert_quiet(clock)
