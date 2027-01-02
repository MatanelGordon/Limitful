"""The scripts and `RedisPyAdapter` against a real server, and the fake beside it.

Set `LIMITFUL_TEST_REDIS_URL` to run these. Each test works under its own random
key prefix and deletes its keys. Expiry is tested with scores written in the past,
so nothing here waits for time to pass.
"""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any, cast

import pytest
import pytest_asyncio
from _redis_helpers import request
from redis.asyncio import Redis

from limitful import DeniedClaim, GrantedClaim, PeerEvicted
from limitful._redis._scripts import (
    CLAIM,
    EXTEND,
    HEARTBEAT,
    LEAVE,
    RELEASE,
    SCRIPTS,
    Script,
    claim_keys,
    members_key,
)
from limitful.redis import (
    LooseRedisSynchronization,
    RedisHealthcheck,
    RedisPyAdapter,
    RedisSynchronization,
    RedisValue,
)
from limitful.testing import FakeRedisAdapter, ManualClock

pytestmark = pytest.mark.redis

HEARTBEAT_EVERY = 5.0
STALE_AFTER = 60.0
# A wall-clock guard for a real server, so that a fault fails instead of hanging.
PATIENCE = 10.0


@pytest_asyncio.fixture
async def redis() -> AsyncIterator[Redis]:
    url = os.environ["LIMITFUL_TEST_REDIS_URL"]
    client = Redis.from_url(url, socket_connect_timeout=2.0, socket_timeout=PATIENCE)
    try:
        await asyncio.wait_for(cast("Any", client.ping()), PATIENCE)
        yield client
    finally:
        await client.aclose()


@pytest_asyncio.fixture
async def prefix(redis: Redis) -> AsyncIterator[str]:
    name = f"limitful-test-{uuid.uuid4().hex}"
    try:
        yield name
    finally:
        keys = [key async for key in redis.scan_iter(match=f"*{name}*")]
        if keys:
            await redis.delete(*keys)


@pytest.fixture
def adapter(redis: Redis) -> RedisPyAdapter:
    return RedisPyAdapter(redis)


async def members_of(redis: Redis, key: str) -> list[str]:
    found = await cast("Any", redis.zrange(key, 0, -1))
    return sorted(member.decode() for member in found)


def health_for(
    adapter: RedisPyAdapter, prefix: str, name: str, clock: ManualClock
) -> RedisHealthcheck:
    # The manual clock never fires the backend timeout: replies are real here.
    return RedisHealthcheck(
        adapter,
        key_prefix=prefix,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        instance_id=name,
        clock=clock,
    )


async def until(condition: Callable[[], object]) -> None:
    """Let real replies arrive until `condition` holds."""

    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(poll(), PATIENCE)


def text(reply: object) -> object:
    if isinstance(reply, list):
        return [text(item) for item in cast("list[object]", reply)]
    return reply.decode() if isinstance(reply, bytes) else reply


def test_every_script_is_exercised_here() -> None:
    assert {script.name for script in SCRIPTS} == {
        "heartbeat",
        "leave",
        "claim",
        "extend",
        "release",
    }


async def test_a_script_the_server_does_not_have_is_sent_once(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    script = Script("echo", f"return '{prefix}'")
    assert await cast("Any", redis.script_exists(script.sha1)) == [False]

    first = await adapter.evalsha_or_eval(script.source, script.sha1, [], [])
    second = await adapter.evalsha_or_eval(script.source, script.sha1, [], [])

    assert first == second == prefix.encode()
    assert await cast("Any", redis.script_exists(script.sha1)) == [True]


async def test_every_script_survives_a_flushed_script_cache(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    await cast("Any", redis.script_flush())
    key = members_key(prefix)

    async def run(script: Script, keys: Sequence[str], args: Sequence[RedisValue]) -> object:
        return await adapter.evalsha_or_eval(script.source, script.sha1, keys, args)

    claims = claim_keys(prefix, "s")
    assert text(await run(HEARTBEAT, [key], ["a", 60_000])) == [1, 0, 0]
    assert await run(CLAIM, claims, [60_000, "one", 1]) == 1
    assert await run(EXTEND, claims, [60_000, "one"]) == 1
    assert await run(RELEASE, claims, ["one"]) == 1
    assert await run(LEAVE, [key], ["a"]) == 1


async def test_server_time_is_the_servers(redis: Redis, adapter: RedisPyAdapter) -> None:
    before = await cast("Any", redis.time())
    seconds = await adapter.server_time()
    after = await cast("Any", redis.time())

    assert before[0] + before[1] / 1e6 <= seconds <= after[0] + after[1] / 1e6


# The same calls on both, so that the fake's twins keep to their scripts. Lower-case
# ids: the server compares strings by its locale, the fake by code point.
async def test_the_fake_answers_as_the_server_does(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    fake = FakeRedisAdapter(clock=ManualClock())
    members = members_key(prefix)
    plain = claim_keys(prefix, "s")
    grouped = claim_keys(prefix, "s", "g{1}")
    other = claim_keys(prefix, "s", "h")
    calls: list[tuple[Script, Sequence[str], list[RedisValue]]] = [
        (HEARTBEAT, [members], ["b", 60_000]),
        (HEARTBEAT, [members], ["a", 60_000]),
        (HEARTBEAT, [members], ["c", 60_000]),
        (HEARTBEAT, [members], ["c", 60_000]),
        (LEAVE, [members], ["b"]),
        (LEAVE, [members], ["b"]),
        (HEARTBEAT, [members], ["c", 60_000]),
        (CLAIM, plain, [60_000, "one", 2]),
        (CLAIM, plain, [60_000, "one", 2]),
        (CLAIM, plain, [60_000, "two", 2]),
        (CLAIM, plain, [60_000, "three", 2]),
        (CLAIM, plain, [60_000, "three", 0]),
        (CLAIM, grouped, [60_000, "four", 3, 1]),
        (CLAIM, grouped, [60_000, "five", 3, 1]),
        (CLAIM, grouped, [60_000, "five", -1, 1]),
        (CLAIM, other, [60_000, "six", 3, 5]),
        (CLAIM, other, [60_000, "six", -1, 5]),
        (EXTEND, grouped, [60_000, "seven", "eight"]),
        (CLAIM, plain, [60_000, "nine", 5]),
        (RELEASE, grouped, ["four", "seven", "unknown"]),
        (RELEASE, grouped, ["four"]),
        (RELEASE, plain, ["one", "two", "eight", "six"]),
        (RELEASE, claim_keys(prefix, "empty"), ["one"]),
    ]

    for script, keys, args in calls:
        real = await adapter.evalsha_or_eval(script.source, script.sha1, keys, args)
        twin = await fake.evalsha_or_eval(script.source, script.sha1, keys, args)
        assert text(twin) == text(real), (script.name, keys, args)
        for key in (members, plain[0], grouped[1], other[1]):
            assert sorted(fake._entries(key)) == await members_of(redis, key), (script.name, key)

    stored = sorted([key.decode() async for key in redis.scan_iter(match=f"*{prefix}*")])
    assert fake.stored_keys() == stored


# RDS-020: the score is the Redis server's time.
async def test_the_heartbeat_score_and_key_lifetime_come_from_the_server(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    key = members_key(prefix)
    async with health_for(adapter, prefix, "a", ManualClock(start=5.0)):
        server = await adapter.server_time()
        score = await cast("Any", redis.zscore(key, "a"))

        assert abs(score / 1000 - server) < 5.0
        assert 0 < await redis.pttl(key) <= STALE_AFTER * 1000
    assert await redis.exists(key) == 0


# RDS-008: a peer removes a member that went stale.
async def test_a_stale_peer_and_its_claim_are_cleaned_up(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    long_ago = (await adapter.server_time() - STALE_AFTER - 1) * 1000
    await cast("Any", redis.zadd(members_key(prefix), {"dead": long_ago}))
    claims = claim_keys(prefix, "s")[0]
    await cast("Any", redis.zadd(claims, {"dead|claim": long_ago}))
    evicted: list[str] = []
    clock = ManualClock()
    health = health_for(adapter, prefix, "a", clock)
    health.subscribe(
        lambda event: evicted.append(event.instance_id) if isinstance(event, PeerEvicted) else None
    )

    async with health, RedisSynchronization(adapter, healthcheck=health) as sync:
        assert evicted == ["dead"]
        assert health.snapshot().live_instances == 1
        assert isinstance(await sync.scope("s").claim(request(1, 1)), GrantedClaim)
        assert await members_of(redis, claims) == ["a|s:i1:c:job-1:0"]


# RDS-022: claims of two instances are counted by one atomic script.
# RDS-004: and the server runs no increment or decrement for them.
async def test_two_instances_share_a_limit(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    await cast("Any", redis.config_resetstat())
    clock = ManualClock()
    first_health = health_for(adapter, prefix, "a", clock)
    second_health = health_for(adapter, prefix, "b", clock)
    async with (
        first_health,
        second_health,
        RedisSynchronization(adapter, healthcheck=first_health) as first,
        RedisSynchronization(adapter, healthcheck=second_health) as second,
    ):
        left, right = first.scope("s"), second.scope("s")
        decisions = await asyncio.gather(
            *(left.claim(request(n, 3, owner="left")) for n in range(5)),
            *(right.claim(request(n, 3, owner="right")) for n in range(5)),
        )
        held = [decision for decision in decisions if isinstance(decision, GrantedClaim)]
        assert len(held) == 3
        assert len(await members_of(redis, claim_keys(prefix, "s")[0])) == 3

        for claim in held:
            await left.release(claim)
            await right.release(claim)
        assert await members_of(redis, claim_keys(prefix, "s")[0]) == []
        assert first.snapshot().state == second.snapshot().state == "healthy"

    assert await redis.exists(members_key(prefix)) == 0
    commands = await cast("Any", redis.info("commandstats"))
    assert "cmdstat_zadd" in commands
    assert not [name for name in commands if "incr" in name or "decr" in name]


async def test_a_grouped_claim_on_the_server(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    clock = ManualClock()
    health = health_for(adapter, prefix, "a", clock)
    async with health, RedisSynchronization(adapter, healthcheck=health) as sync:
        scope = sync.scope("s")
        first = await scope.claim(request(1, 1, group="x", global_limit=2))
        assert isinstance(first, GrantedClaim)
        assert isinstance(await scope.claim(request(2, 1, group="x", global_limit=2)), DeniedClaim)
        assert isinstance(await scope.claim(request(3, 1, group="y", global_limit=2)), GrantedClaim)
        assert isinstance(await scope.claim(request(4, 1, group="z", global_limit=2)), DeniedClaim)
        await scope.release(first)
        assert isinstance(await scope.claim(request(5, 1, group="x", global_limit=2)), GrantedClaim)
    assert [key async for key in redis.scan_iter(match=f"*{prefix}*")] == []


async def test_a_heartbeat_extends_the_lease_of_a_running_claim(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    clock = ManualClock()
    health = health_for(adapter, prefix, "a", clock)
    async with health, RedisSynchronization(adapter, healthcheck=health) as sync:
        assert isinstance(await sync.scope("s").claim(request(1, 1)), GrantedClaim)
        key = claim_keys(prefix, "s")[0]
        member = "a|s:i1:c:job-1:0"
        soon = (await adapter.server_time() + 1) * 1000
        await cast("Any", redis.zadd(key, {member: soon}))

        await clock.advance(HEARTBEAT_EVERY)

        async def extended() -> None:
            while await cast("Any", redis.zscore(key, member)) <= soon:
                await asyncio.sleep(0.005)

        await asyncio.wait_for(extended(), PATIENCE)


async def test_two_loose_instances_divide_a_limit(adapter: RedisPyAdapter, prefix: str) -> None:
    clock = ManualClock()
    first_health = health_for(adapter, prefix, "a", clock)
    second_health = health_for(adapter, prefix, "b", clock)
    async with (
        first_health,
        second_health,
        LooseRedisSynchronization(healthcheck=first_health) as first,
        LooseRedisSynchronization(healthcheck=second_health) as second,
    ):
        await clock.advance(HEARTBEAT_EVERY)
        await until(lambda: first_health.snapshot().live_instances == 2)
        await clock.advance(60.0)
        await until(lambda: first.snapshot().live_instances == 2)
        assert second.snapshot().live_instances == 2


async def test_the_default_clock_works_against_a_real_server(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    async with (
        RedisSynchronization(
            adapter,
            key_prefix=prefix,
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            backend_timeout=PATIENCE,
        ) as sync,
    ):
        scope = sync.scope("s")
        decision = await scope.claim(request(1, 1))
        assert isinstance(decision, GrantedClaim)
        await scope.release(decision)
        assert sync.snapshot().state == "healthy"
    assert await redis.exists(members_key(prefix)) == 0


async def test_the_claim_key_always_outlives_its_newest_lease(redis: Redis, prefix: str) -> None:
    key = claim_keys(prefix, "s")[0]

    async def lifetime_after(script: Script, *arguments: str | int) -> int:
        await cast("Any", redis.eval(script.source, 1, key, *arguments))
        return int(await cast("Any", redis.pttl(key)))

    assert 0 < await lifetime_after(CLAIM, 30_000, "a|1", -1) <= 30_000
    assert 30_000 < await lifetime_after(CLAIM, 90_000, "a|2", -1) <= 90_000
    # A shorter lease never shortens what an older claim still needs.
    assert 60_000 < await lifetime_after(CLAIM, 1_000, "a|3", -1) <= 90_000
    assert 90_000 < await lifetime_after(EXTEND, 150_000, "a|1") <= 150_000


async def test_a_lease_that_ends_now_has_ended(redis: Redis, prefix: str) -> None:
    key = claim_keys(prefix, "s")[0]
    # The server's time made fixed, so that a lease can end exactly "now".
    at_1000 = CLAIM.source.replace("redis.call('TIME')", "{1000, 0}")
    await cast("Any", redis.zadd(key, {"a|1": 1_000_000}))

    reply = await cast("Any", redis.eval(at_1000, 1, key, 1_000, "b|1", 1))

    assert reply == 1


async def test_a_repeated_claim_is_granted_even_when_the_set_is_full(
    redis: Redis, prefix: str
) -> None:
    key = claim_keys(prefix, "s")[0]

    async def claim(member: str) -> object:
        return await cast("Any", redis.eval(CLAIM.source, 1, key, 30_000, member, 1))

    assert [await claim("a|1"), await claim("a|1"), await claim("a|2")] == [1, 1, 0]


async def test_a_forgotten_instance_is_told_so(redis: Redis, prefix: str) -> None:
    key = members_key(prefix)

    async def beat() -> object:
        reply = await cast("Any", redis.eval(HEARTBEAT.source, 1, key, "a", 30_000))
        return reply[2]

    first, second = await beat(), await beat()
    await cast("Any", redis.zadd(key, {"a": 1}))  # a score long past its staleness
    stale = await beat()
    await cast("Any", redis.delete(key))

    assert [first, second, stale, await beat()] == [0, 1, 0, 0]


async def test_names_with_half_a_character_and_a_key_of_another_type(
    redis: Redis, adapter: RedisPyAdapter, prefix: str
) -> None:
    lone = "user-\ud83d"
    await cast("Any", redis.set(claim_keys(prefix, "taken")[0], "not ours"))
    async with RedisSynchronization(
        adapter,
        key_prefix=prefix,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=ManualClock(),
    ) as sync:
        scope = sync.scope(lone)
        decision = await scope.claim(request(lone, 5, scope=lone))
        assert isinstance(decision, GrantedClaim)
        await scope.release(decision)
        taken = sync.scope("taken")
        assert isinstance(await taken.claim(request(1, 5, scope="taken")), GrantedClaim)

        assert (sync.snapshot().state, scope.status().state) == ("healthy", "healthy")
        assert taken.status().state == "degraded"
