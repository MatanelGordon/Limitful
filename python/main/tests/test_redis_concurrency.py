"""The cap on Redis calls in flight: the library's own load is never read as an outage."""

import asyncio
from collections.abc import AsyncIterator, Coroutine
from typing import Any

import pytest
import pytest_asyncio
from _redis_helpers import (
    HEARTBEAT_EVERY,
    PREFIX,
    STALE_AFTER,
    Link,
    entries,
    request,
)

from limitful import (
    ClaimDecision,
    ControllerClosedError,
    GrantedClaim,
    SynchronizationDegraded,
)
from limitful.redis import RedisSynchronization
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"
# What redis-py 8 allows by default.
POOL = 100


class Instance:
    def __init__(self, server: FakeRedisAdapter, clock: ManualClock, **options: Any) -> None:
        self.link = Link(server, clock=clock)
        self.link.pool = POOL
        self.sync = RedisSynchronization(
            self.link,
            key_prefix=PREFIX,
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            instance_id="a",
            clock=clock,
            **options,
        )
        self.events = EventRecorder()
        self.sync.subscribe(self.events)
        self.scope = self.sync.scope("s")

    def claim(self, number: int, limit: int = 5_000) -> "Coroutine[Any, Any, ClaimDecision]":
        return self.scope.claim(request(number, limit, owner="a"))


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


@pytest_asyncio.fixture
async def one(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Instance]:
    built = Instance(server, clock)
    async with built.sync:
        yield built
        built.link.up()
        built.link.latency = 0.0


async def run_out(clock: ManualClock, tasks: list["asyncio.Task[Any]"], step: float) -> None:
    for _ in range(1_000):
        if all(task.done() for task in tasks):
            return
        await clock.advance(step)
    raise AssertionError("the calls never finished")


async def test_a_burst_of_claims_and_releases_stays_within_the_pool_and_healthy(
    one: Instance, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    one.link.latency = 0.2
    claims = [asyncio.create_task(one.claim(number)) for number in range(1_000)]
    await run_out(clock, claims, 0.2)
    decisions = [task.result() for task in claims]
    granted = [decision for decision in decisions if isinstance(decision, GrantedClaim)]
    assert (len(granted), len(entries(server, CLAIMS))) == (1_000, 1_000)
    sent = one.link.count("release")

    releases = [asyncio.create_task(one.scope.release(claim)) for claim in granted]
    await run_out(clock, releases, 0.2)

    assert entries(server, CLAIMS) == {}
    # Releases that wait go together.
    assert one.link.count("release") - sent <= 40
    assert one.link.peak <= 32
    assert one.sync.snapshot().state == "healthy"
    assert one.events.of_type(SynchronizationDegraded) == []


async def test_the_timeout_starts_when_a_call_is_sent(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    built = Instance(server, clock, max_concurrent_calls=2)
    async with built.sync:
        built.link.latency = 0.4  # under backend_timeout, but 5 rounds take 2 s
        claims = [asyncio.create_task(built.claim(number)) for number in range(10)]
        await run_out(clock, claims, 0.1)
        assert built.link.peak == 2
        assert built.sync.snapshot().state == "healthy"
        assert len(entries(server, CLAIMS)) == 10
        built.link.latency = 0.0


async def test_claims_waiting_for_the_cap_are_not_sent_once_redis_is_down(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    built = Instance(server, clock, max_concurrent_calls=4)
    async with built.sync:
        built.link.stalled.add("claim")
        claims = [asyncio.create_task(built.claim(number)) for number in range(200)]
        await settle()

        await clock.advance(0.5)

        assert all(task.done() for task in claims)
        assert all(isinstance(task.result(), GrantedClaim) for task in claims)
        assert built.link.count("claim") == 4
        built.link.up()


async def test_releases_waiting_for_the_cap_are_kept_once_redis_is_down(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    built = Instance(server, clock, max_concurrent_calls=1)
    async with built.sync:
        other = built.sync.scope("other")
        first = await built.claim(1)
        second = await other.claim(request(2, 5, scope="other", owner="a"))
        assert isinstance(first, GrantedClaim) and isinstance(second, GrantedClaim)
        built.link.stalled.add("release")
        releases = [
            asyncio.create_task(built.scope.release(first)),
            asyncio.create_task(other.release(second)),
        ]
        await settle()

        await clock.advance(0.5)

        assert all(task.done() for task in releases)
        assert built.link.count("release") == 1
        built.link.up()
        await clock.advance(HEARTBEAT_EVERY)
        assert server.stored_keys() == [f"{PREFIX}:members"]


async def test_a_claim_waiting_for_the_cap_fails_as_closed_when_the_provider_closes(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    built = Instance(server, clock, max_concurrent_calls=1)
    async with built.sync:
        gate = built.link.gates["claim"] = asyncio.Event()
        # The limit is full once the first claim is in, and Redis is healthy.
        first = asyncio.create_task(built.claim(1, limit=1))
        await settle()  # its call is out, and holds the only slot
        second = asyncio.create_task(built.claim(2, limit=1))
        await settle()
        closing = asyncio.create_task(built.sync.aclose())
        await settle()
        gate.set()
        results = await asyncio.gather(first, second, return_exceptions=True)
        await closing

    assert [type(result) for result in results] == [ControllerClosedError] * 2
    assert built.link.count("claim") == 1
    assert entries(server, CLAIMS) == {}
    assert built.events.of_type(SynchronizationDegraded) == []


@pytest.mark.parametrize(("value", "error"), [(0, ValueError), (1.5, TypeError), (None, TypeError)])
def test_the_cap_is_a_positive_integer(
    value: Any, error: type[Exception], server: FakeRedisAdapter, clock: ManualClock
) -> None:
    with pytest.raises(error, match="max_concurrent_calls"):
        Instance(server, clock, max_concurrent_calls=value)
