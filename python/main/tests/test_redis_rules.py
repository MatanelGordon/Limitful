"""Rules of the Redis synchronizers that a one-line slip would break quietly."""

import asyncio
from collections.abc import AsyncIterator
from typing import cast

import pytest
import pytest_asyncio
from _redis_helpers import (
    HEARTBEAT_EVERY,
    PREFIX,
    STALE_AFTER,
    Cluster,
    Link,
    entries,
    healthcheck,
    request,
)
from redis.asyncio import Redis
from redis.exceptions import NoScriptError, ResponseError

from limitful import GrantedClaim
from limitful._redis._scripts import CLAIM, claim_keys, claim_member
from limitful.redis import RedisPyAdapter, RedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


@pytest_asyncio.fixture
async def cluster(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Cluster]:
    built = Cluster(server, clock)
    yield built
    await built.close()


async def test_every_claim_of_a_large_and_wide_load_is_extended(
    cluster: Cluster, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    a = await cluster.join("a")
    assert await a.fill(1_001) == 1_001
    scopes = [a.sync.scope(f"n{number}") for number in range(40)]
    for number, scope in enumerate(scopes):
        await scope.claim(request(number, 5, scope=f"n{number}", owner="a"))

    await clock.advance(STALE_AFTER * 2)

    assert len(entries(server, CLAIMS)) == 1_001
    assert all(len(entries(server, f"{PREFIX}:claims:n{number}")) == 1 for number in range(40))


async def test_a_claim_granted_during_an_outage_is_removed_when_its_job_ends(
    cluster: Cluster, server: FakeRedisAdapter
) -> None:
    a = await cluster.join("a")
    a.link.down()
    assert await a.claim(5)
    a.link.up()
    await cluster.beat()
    assert len(entries(server, CLAIMS)) == 1

    await a.release_all()

    assert entries(server, CLAIMS) == {}


async def test_the_count_is_held_for_one_heartbeat_after_recovery(cluster: Cluster) -> None:
    a, b = await cluster.join("a"), await cluster.join("b")
    await cluster.beat()
    a.link.down()
    await cluster.beat()
    await b.close()
    a.link.up()

    await cluster.beat()

    assert (a.sync.snapshot().state, a.sync.snapshot().live_instances) == ("healthy", 2)
    await cluster.beat()
    assert a.sync.snapshot().live_instances == 1


async def test_what_was_granted_while_reconciling_is_written_at_once(
    cluster: Cluster, server: FakeRedisAdapter
) -> None:
    a = await cluster.join("a")
    a.link.down()
    assert await a.claim(5)
    a.link.up()
    gate = a.link.gates["extend"] = asyncio.Event()
    await cluster.beat()
    assert a.sync.snapshot().state == "recovering"
    assert await a.claim(5)

    gate.set()
    await settle()

    assert a.sync.snapshot().state == "healthy"
    assert len(entries(server, CLAIMS)) == 2


async def test_a_failure_from_before_a_recovery_does_not_degrade_again(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    link = Link(server, clock=clock)
    async with (
        healthcheck(link, clock) as health,
        RedisSynchronization(link, healthcheck=health, backend_timeout=100.0) as sync,
    ):
        gate = link.gates["claim"] = asyncio.Event()
        late = asyncio.create_task(sync.scope("s").claim(request(1, 5)))
        await settle()
        link.failing = {"heartbeat"}
        await clock.advance(HEARTBEAT_EVERY)
        link.failing = set()
        await clock.advance(HEARTBEAT_EVERY)
        assert sync.snapshot().state == "healthy"

        link.failing = {"claim"}
        gate.set()
        await late

        assert sync.snapshot().state == "healthy"
        link.failing = set()


async def test_a_call_that_timed_out_is_cancelled(cluster: Cluster, clock: ManualClock) -> None:
    a = await cluster.join("a")
    a.link.stalled.add("claim")
    claim = asyncio.create_task(a.claim(5))
    await settle()

    await clock.advance(0.5)

    assert await claim
    assert a.link.cancelled == 1


async def test_a_repeated_claim_is_granted_even_when_the_set_is_full(
    server: FakeRedisAdapter,
) -> None:
    arguments: list[str | int] = [1_000, "a|1", 1]

    replies = [
        await server.evalsha_or_eval(CLAIM.source, CLAIM.sha1, [CLAIMS], arguments)
        for _ in range(2)
    ]

    assert replies == [1, 1]


async def test_a_lease_that_ends_now_has_ended(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    async def claim(member: str) -> object:
        return await server.evalsha_or_eval(CLAIM.source, CLAIM.sha1, [CLAIMS], [1_000, member, 1])

    assert await claim("a|1") == 1
    await clock.advance(1.0)

    assert await claim("b|1") == 1


async def test_a_claim_key_expires_with_its_newest_lease(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    for lease, member in [(1_000, "a|1"), (3_000, "a|2"), (2_000, "a|3")]:
        await server.evalsha_or_eval(CLAIM.source, CLAIM.sha1, [CLAIMS], [lease, member, -1])

    await clock.advance(2.999)
    assert server.stored_keys() == [CLAIMS]
    await clock.advance(0.001)
    assert server.stored_keys() == []


def test_names_that_differ_never_share_a_key_or_a_member() -> None:
    assert claim_keys(PREFIX, "a:b") != claim_keys(PREFIX, "a%3Ab")
    assert claim_keys(PREFIX, "s", "{g}") != claim_keys(PREFIX, "s", "%7Bg%7D")
    assert claim_member("a|b", "c") != claim_member("a", "b|c")
    assert claim_member("a|b", "c") != claim_member("a%7Cb", "c")


class Client:
    """The two calls of `redis.asyncio.Redis` that run a script."""

    def __init__(self, error: Exception) -> None:
        self.error = error
        self.evals = 0

    async def evalsha(self, sha1: str, count: int, *values: object) -> object:
        raise self.error

    async def eval(self, script: str, count: int, *values: object) -> object:
        self.evals += 1
        return 1


async def test_the_source_is_sent_only_when_the_server_lacks_the_script() -> None:
    lacking = Client(NoScriptError("No matching script"))
    refusing = Client(ResponseError("OOM command not allowed"))

    assert await RedisPyAdapter(cast(Redis, lacking)).evalsha_or_eval("s", "h", [], []) == 1
    with pytest.raises(ResponseError):
        await RedisPyAdapter(cast(Redis, refusing)).evalsha_or_eval("s", "h", [], [])

    assert (lacking.evals, refusing.evals) == (1, 0)


async def test_a_repeated_identity_is_not_counted_twice_by_a_full_provider(
    cluster: Cluster,
) -> None:
    a = await cluster.join("a")
    scope = a.sync.scope("s")

    first = await scope.claim(request(1, 1, owner="a"))
    again = await scope.claim(request(1, 1, owner="a"))

    assert isinstance(first, GrantedClaim) and isinstance(again, GrantedClaim)
