"""Names and keys Redis cannot take: one bad claim or key must not cost the whole provider.

A failure that belongs to one key or claim is not an outage. It is answered from
the local share and reported for its scope; the other scopes keep asking Redis.
"""

import json
from collections.abc import AsyncIterator, Sequence

import pytest
import pytest_asyncio
from _redis_helpers import (
    HEARTBEAT_EVERY,
    PREFIX,
    STALE_AFTER,
    Link,
    entries,
    healthcheck,
    request,
)

from limitful import GrantedClaim, SynchronizationDegraded, SynchronizationRecovered
from limitful._redis._scripts import claim_keys, claim_member
from limitful.redis import RedisHealthcheck, RedisSynchronization, RedisValue
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock

# Half an emoji, as JSON from a browser may carry it. UTF-8 has no form for it.
LONE: str = json.loads('"user-\\ud83d"')
CLAIMS = f"{PREFIX}:claims:s"


class Instance:
    def __init__(self, server: FakeRedisAdapter, clock: ManualClock) -> None:
        self.link = Link(server, clock=clock)
        self.sync = RedisSynchronization(
            self.link,
            key_prefix=PREFIX,
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            instance_id="a",
            clock=clock,
        )
        self.events = EventRecorder()
        self.sync.subscribe(self.events)


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


@pytest_asyncio.fixture
async def one(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Instance]:
    built = Instance(server, clock)
    async with built.sync:
        yield built
        built.link.up()


async def test_the_fake_refuses_what_redis_py_cannot_encode(server: FakeRedisAdapter) -> None:
    keys: Sequence[str] = [f"{PREFIX}:members"]
    arguments: Sequence[RedisValue] = [LONE, 1000]
    with pytest.raises(UnicodeEncodeError):
        await server.evalsha_or_eval("", "unused", keys, arguments)
    with pytest.raises(UnicodeEncodeError):
        await server.evalsha_or_eval("", "unused", [LONE], [])


async def test_a_job_id_with_a_lone_surrogate_is_claimed_and_released(
    one: Instance, server: FakeRedisAdapter
) -> None:
    scope = one.sync.scope("s")

    decision = await scope.claim(request(LONE, 5, owner="a"))

    assert isinstance(decision, GrantedClaim)
    assert len(entries(server, CLAIMS)) == 1
    await scope.release(decision)
    assert entries(server, CLAIMS) == {}
    assert one.sync.snapshot().state == "healthy"
    assert one.events.of_type(SynchronizationDegraded) == []


async def test_a_scope_and_group_with_a_lone_surrogate(
    one: Instance, server: FakeRedisAdapter
) -> None:
    scope = one.sync.scope(LONE)

    decision = await scope.claim(request(1, 5, scope=LONE, group=LONE, owner="a"))

    assert isinstance(decision, GrantedClaim)
    assert len(server.stored_keys()) == 3  # members, the claims and the group's
    assert one.sync.snapshot().state == "healthy"


def test_escaped_surrogates_do_not_collide_with_text_that_looks_like_them() -> None:
    assert claim_keys(PREFIX, "\ud83d") != claim_keys(PREFIX, "%uD83D")
    assert claim_member("a", "c:\ud83d:0") != claim_member("a", "c:%25uD83D:0")


@pytest.mark.parametrize("option", ["key_prefix", "instance_id"])
def test_a_configured_name_that_cannot_be_encoded_is_rejected(
    option: str, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    names = {"key_prefix": PREFIX, "instance_id": "a", option: LONE}

    with pytest.raises(ValueError, match=option):
        RedisHealthcheck(
            server,
            key_prefix=names["key_prefix"],
            instance_id=names["instance_id"],
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            clock=clock,
        )


async def test_a_key_of_another_type_costs_only_its_own_scope(
    one: Instance, clock: ManualClock
) -> None:
    one.link.wrong_type.add(claim_keys(PREFIX, "taken")[0])
    taken, other = one.sync.scope("taken"), one.sync.scope("other")

    decision = await taken.claim(request(1, 5, scope="taken", owner="a"))
    again = await taken.claim(request(2, 5, scope="taken", owner="a"))
    await clock.advance(HEARTBEAT_EVERY)

    assert isinstance(decision, GrantedClaim) and isinstance(again, GrantedClaim)
    assert one.sync.snapshot().state == "healthy"
    assert taken.status().state == "degraded"
    assert other.status().state == "healthy"
    # Reported once for the scope, without the server's message.
    [event] = one.events.of_type(SynchronizationDegraded)
    assert (event.scope, event.source) == ("taken", one.sync.name)
    assert "WRONGTYPE" not in event.reason
    before = one.link.count("claim")
    assert isinstance(await other.claim(request(3, 5, scope="other", owner="a")), GrantedClaim)
    assert one.link.count("claim") == before + 1


async def test_a_scope_error_still_holds_the_local_share(one: Instance) -> None:
    one.link.wrong_type.add(claim_keys(PREFIX, "taken")[0])
    taken = one.sync.scope("taken")
    await taken.claim(request(1, 1, scope="taken", owner="a"))

    denied = await taken.claim(request(2, 1, scope="taken", owner="a"))

    assert not isinstance(denied, GrantedClaim)
    assert denied.retry == "at"  # a fixed key is not announced, so ask again


async def test_a_repaired_key_is_used_again_and_the_held_claims_are_recorded(
    one: Instance, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    key = claim_keys(PREFIX, "taken")[0]
    one.link.wrong_type.add(key)
    taken = one.sync.scope("taken")
    await taken.claim(request(1, 5, scope="taken", owner="a"))

    one.link.wrong_type.clear()
    await clock.advance(HEARTBEAT_EVERY)

    assert len(entries(server, key)) == 1
    assert taken.status().state == "healthy"
    assert len(one.events.of_type(SynchronizationRecovered)) == 1


async def test_a_removal_is_dropped_once_its_lease_has_ended(
    one: Instance, clock: ManualClock
) -> None:
    scope = one.sync.scope("s")
    decision = await scope.claim(request(1, 5, owner="a"))
    assert isinstance(decision, GrantedClaim)
    one.link.wrong_type.add(CLAIMS)
    await scope.release(decision)
    await clock.advance(STALE_AFTER)
    sent = one.link.count("release")

    for _ in range(3):
        await clock.advance(HEARTBEAT_EVERY)

    assert one.link.count("release") == sent
    assert one.sync.snapshot().state == "healthy"


async def test_a_removal_of_a_dead_lease_is_not_sent_after_a_long_outage(
    one: Instance, clock: ManualClock
) -> None:
    scope = one.sync.scope("s")
    decision = await scope.claim(request(1, 5, owner="a"))
    assert isinstance(decision, GrantedClaim)
    one.link.down()
    await scope.release(decision)
    await clock.advance(STALE_AFTER + HEARTBEAT_EVERY)
    sent = one.link.count("release")

    one.link.up()
    await clock.advance(HEARTBEAT_EVERY)

    assert one.sync.snapshot().state == "healthy"
    assert one.link.count("release") == sent


async def test_a_shared_healthcheck_stays_healthy_over_a_bad_key(
    server: FakeRedisAdapter, clock: ManualClock
) -> None:
    link = Link(server, clock=clock)
    link.wrong_type.add(CLAIMS)
    async with (
        healthcheck(link, clock) as health,
        RedisSynchronization(link, healthcheck=health) as sync,
    ):
        await sync.scope("s").claim(request(1, 5))
        assert health.snapshot().state == "healthy"
