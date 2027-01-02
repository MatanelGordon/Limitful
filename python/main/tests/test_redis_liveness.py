"""What an instance can tell about its own membership, and must say out loud."""

import asyncio
import threading
from collections.abc import Sequence
from typing import Any

import pytest
from _redis_helpers import (
    HEARTBEAT_EVERY,
    PREFIX,
    STALE_AFTER,
    Cluster,
    Link,
    flush,
    healthcheck,
    request,
)

from limitful import GrantedClaim, SynchronizationDegraded, SynchronizationRecovered
from limitful._redis._scripts import claim_keys, members_key
from limitful.redis import RedisHealthcheck, RedisSynchronization, RedisValue
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle


def build(clock: ManualClock, every: float, stale: float, timeout: float = 0.5) -> object:
    return RedisHealthcheck(
        FakeRedisAdapter(clock=clock),
        key_prefix=PREFIX,
        heartbeat_every=every,
        stale_after=stale,
        backend_timeout=timeout,
        clock=clock,
    )


@pytest.mark.parametrize(
    ("every", "stale", "timeout", "minimum"),
    [(5.0, 7.0, 0.5, "10.5"), (5.0, 10.4, 0.5, "10.5"), (0.5, 0.505, 0.5, "1.5")],
)
def test_a_lease_that_one_lost_heartbeat_ends_is_rejected(
    every: float, stale: float, timeout: float, minimum: str, clock: ManualClock
) -> None:
    with pytest.raises(ValueError, match=f"stale_after .* at least {minimum}"):
        build(clock, every, stale, timeout)


@pytest.mark.parametrize(("every", "stale"), [(5.0, 10.5), (10.0, 45.0), (0.2, 0.9)])
def test_the_smallest_safe_lease_is_accepted(
    every: float, stale: float, clock: ManualClock
) -> None:
    build(clock, every, stale)


async def test_one_lost_heartbeat_never_ends_a_lease() -> None:
    clock = ManualClock()
    cluster = Cluster(FakeRedisAdapter(clock=clock), clock, every=5.0, stale=10.5)
    holder, other = await cluster.join("h"), await cluster.join("o")
    await cluster.beat()
    assert await holder.fill(4) == 4
    await clock.advance(4.9)
    holder.link.down()
    await clock.advance(0.5)
    holder.link.up()

    for _ in range(40):
        await clock.advance(0.25)
        assert await other.fill(4) == 0

    await cluster.close()


async def test_data_lost_between_two_heartbeats_is_reported_and_not_handed_out_again() -> None:
    clock = ManualClock()
    server = FakeRedisAdapter(clock=clock)
    cluster = Cluster(server, clock)
    a, b = await cluster.join("a"), await cluster.join("b")
    await cluster.beat()
    assert await a.fill(5) == 5
    seen = EventRecorder()
    a.sync.subscribe(seen)
    await clock.advance(1.0)

    flush(server)
    await clock.advance(HEARTBEAT_EVERY - 1.0)

    [degraded] = seen.of_type(SynchronizationDegraded)
    assert degraded.reason == "forgotten-by-backend"
    assert len(seen.of_type(SynchronizationRecovered)) == 1
    assert a.sync.snapshot().state == "healthy"
    # What runs here is recorded again, and nothing new is taken beside peers yet.
    assert await a.fill(20) == 0
    assert await b.fill(5) == 0
    await cluster.close()


async def test_a_first_heartbeat_is_not_a_forgotten_one(clock: ManualClock) -> None:
    seen = EventRecorder()
    sync = RedisSynchronization(
        FakeRedisAdapter(clock=clock),
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=clock,
    )
    sync.subscribe(seen)
    async with sync:
        await clock.advance(HEARTBEAT_EVERY * 3)

    assert seen.of_type(SynchronizationDegraded) == []


def heartbeat_tasks() -> "list[asyncio.Task[Any]]":
    found: list[asyncio.Task[Any]] = []
    for task in asyncio.all_tasks():
        if getattr(task.get_coro(), "__qualname__", "") == "Membership._run":
            found.append(task)
    return found


async def test_a_heartbeat_cancelled_from_outside_is_reported_and_restarted() -> None:
    clock = ManualClock()
    cluster = Cluster(FakeRedisAdapter(clock=clock), clock)
    a = await cluster.join("a")
    seen = EventRecorder()
    a.sync.subscribe(seen)
    [beating] = heartbeat_tasks()

    beating.cancel()
    await settle()

    assert a.sync.snapshot().state == "degraded"
    [degraded] = seen.of_type(SynchronizationDegraded)
    assert degraded.reason == "heartbeat-stopped"

    await a.claim(5)  # the next use starts it again
    await settle()

    assert a.sync.snapshot().state == "healthy"
    assert len(heartbeat_tasks()) == 1
    await cluster.close()


async def test_a_heartbeat_cancelled_before_it_ran_does_not_hang_the_first_claim(
    clock: ManualClock,
) -> None:
    sync = RedisSynchronization(
        FakeRedisAdapter(clock=clock),
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=clock,
    )
    claim = asyncio.create_task(sync.scope("s").claim(request(1, 5)))
    for _ in range(100):
        await asyncio.sleep(0)
        if heartbeat_tasks():
            break
    for task in heartbeat_tasks():
        task.cancel()
    await settle()

    assert claim.done()
    await sync.aclose()


async def test_closing_a_shared_healthcheck_first_is_announced(clock: ManualClock) -> None:
    server = FakeRedisAdapter(clock=clock)
    health = healthcheck(server, clock)
    seen, own = EventRecorder(), EventRecorder()
    health.subscribe(own)
    async with RedisSynchronization(server, healthcheck=health) as sync:
        sync.subscribe(seen)
        assert isinstance(await sync.scope("s").claim(request(1, 4)), GrantedClaim)

        await health.aclose()

        [degraded] = seen.of_type(SynchronizationDegraded)
        assert (degraded.reason, degraded.source) == ("healthcheck-closed", sync.name)
        assert len(own.of_type(SynchronizationDegraded)) == 1
        assert sync.snapshot().state == "degraded"


async def test_closing_in_the_documented_order_announces_nothing(clock: ManualClock) -> None:
    server = FakeRedisAdapter(clock=clock)
    seen = EventRecorder()
    async with healthcheck(server, clock) as health:
        health.subscribe(seen)
        async with RedisSynchronization(server, healthcheck=health) as sync:
            await sync.scope("s").claim(request(1, 4))

    assert seen.of_type(SynchronizationDegraded) == []


def used_on_another_loop(clock: ManualClock) -> RedisHealthcheck:
    health = healthcheck(FakeRedisAdapter(clock=clock), clock)

    async def use() -> None:
        async with health:
            pass

    thread = threading.Thread(target=lambda: asyncio.run(use()))
    thread.start()
    thread.join()
    return health


@pytest.mark.parametrize("operation", ["claim", "wait_changed"])
async def test_a_synchronizer_on_another_loop_than_its_healthcheck_is_refused(
    operation: str, clock: ManualClock
) -> None:
    health = used_on_another_loop(clock)
    sync = RedisSynchronization(FakeRedisAdapter(clock=clock), healthcheck=health)
    scope = sync.scope("s")

    with pytest.raises(RuntimeError, match="redis-healthcheck.*another event loop"):
        if operation == "claim":
            await scope.claim(request(1, 2))
        else:
            await scope.wait_changed()

    await sync.aclose()


class Slow:
    """Replies that arrive when `deadline` does, and need a few loop turns to be read."""

    def __init__(self, server: FakeRedisAdapter, clock: ManualClock, turns: int) -> None:
        self.server, self.clock, self.turns = server, clock, turns
        self.delay = 0.0

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        if self.delay:
            await self.clock.sleep_until(self.clock.now() + self.delay)
            for _ in range(self.turns):
                await asyncio.sleep(0)
        return await self.server.evalsha_or_eval(script, sha1, keys, args)

    async def server_time(self) -> float:
        return await self.server.server_time()


@pytest.mark.parametrize("turns", [1, 3, 10])
async def test_a_reply_that_arrived_as_the_timer_fired_is_read(
    turns: int, clock: ManualClock
) -> None:
    server = FakeRedisAdapter(clock=clock)
    slow = Slow(server, clock, turns)
    async with RedisSynchronization(
        slow,
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=clock,
    ) as sync:
        slow.delay = 0.5  # exactly the backend timeout
        claim = asyncio.create_task(sync.scope("s").claim(request(1, 5)))
        await settle()

        await clock.advance(0.5)

        assert isinstance(claim.result(), GrantedClaim)
        assert sync.snapshot().state == "healthy"
        slow.delay = 0.0


def test_a_prefix_cannot_be_chosen_so_that_two_keys_collide(clock: ManualClock) -> None:
    # Prefix "a:claims" would keep its members where prefix "a" keeps scope "members".
    assert members_key("a:claims") == claim_keys("a", "members")[0]
    with pytest.raises(ValueError, match="key_prefix must not end with ':claims'"):
        RedisHealthcheck(
            FakeRedisAdapter(clock=clock),
            key_prefix="a:claims",
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            clock=clock,
        )


async def test_the_event_says_what_failed_without_the_client_s_message(
    clock: ManualClock,
) -> None:
    class Down(FakeRedisAdapter):
        async def evalsha_or_eval(
            self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
        ) -> object:
            raise ConnectionError("Error 111 connecting to secret-host:6379. Connection refused.")

    seen = EventRecorder()
    sync = RedisSynchronization(
        Down(clock=clock),
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=clock,
    )
    sync.subscribe(seen)
    async with sync:
        pass

    [degraded] = seen.of_type(SynchronizationDegraded)
    assert degraded.reason == "backend-error: ConnectionError: the Redis call failed"


async def test_the_link_helper_counts_only_claims_and_releases(clock: ManualClock) -> None:
    link = Link(FakeRedisAdapter(clock=clock), clock=clock)
    async with healthcheck(link, clock):
        assert (link.count("heartbeat"), link.peak) == (1, 0)
