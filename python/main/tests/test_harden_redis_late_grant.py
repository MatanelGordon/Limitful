"""A claim answered late: Redis has decided, but the instance has moved on.

While a claim's reply is out, another call can fail, the instance can recover,
the caller can be cancelled and the synchronizer can be closed. In each order the
instance must not run more than it may, the claim that is not used must leave
Redis long before its lease ends, and the refused job must start later.
"""

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import cast

import pytest
import pytest_asyncio
from _redis_helpers import PREFIX, Cluster, Instance, entries, request

from limitful import (
    ClaimDecision,
    ControllerClosedError,
    DeniedClaim,
    GrantedClaim,
    RateController,
    SynchronizationClaim,
)
from limitful._redis._provider import RedisScope
from limitful._redis._scripts import claim_keys
from limitful.testing import FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"
# Before the second heartbeat, by less than `backend_timeout`: a claim sent now is
# still in time when that heartbeat has been answered.
BEFORE_BEAT = 4.8
PAST_BEAT = 0.2


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


@pytest_asyncio.fixture
async def cluster(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Cluster]:
    built = Cluster(server, clock)
    yield built
    # A test that failed half way must not leave a call that close would wait for:
    # its timeout is on the manual clock, which no longer moves.
    for one in built.instances:
        for gate in one.link.gates.values():
            gate.set()
    for one in built.instances:
        await one.close()


class Replies:
    """Calls of one script reach the server; their replies wait for `arrive`."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, one: Instance, script: str) -> None:
        self.arrived = asyncio.Event()
        self._error: Exception | None = None
        # Among the link's gates, so that the cluster opens it in the end.
        one.link.gates[f"{script} reply"] = self.arrived
        send = one.link._send

        async def held(
            name: str,
            source: str,
            sha1: str,
            keys: Sequence[str],
            args: Sequence[str | bytes | int | float],
        ) -> object:
            reply = await send(name, source, sha1, keys, args)
            if name == script and not self.arrived.is_set():
                await self.arrived.wait()
                if self._error is not None:
                    raise self._error
            return reply

        monkeypatch.setattr(one.link, "_send", held)

    async def arrive(self, error: Exception | None = None) -> None:
        self._error = error
        self.arrived.set()
        await settle()


async def sent(one: Instance, asked: SynchronizationClaim) -> "asyncio.Task[ClaimDecision]":
    claiming = asyncio.create_task(one.scope.claim(asked))
    await settle()
    return claiming


async def another_call_fails(one: Instance) -> None:
    """A release of this instance fails, so it is degraded."""
    one.link.failing = {"release"}
    await one.scope.release(GrantedClaim(identity=request("gone", 1, owner=one.name).identity))
    await settle()
    assert one.health.snapshot().state == "degraded"


def members(server: FakeRedisAdapter, key: str = CLAIMS) -> list[str]:
    return sorted(member.split("|")[1] for member in entries(server, key))


def held_here(one: Instance) -> int:
    return len(cast("RedisScope", one.scope).ledger)


def claim_id(asked: SynchronizationClaim) -> str:
    return asked.identity.claim_id


# RDS-015: a grant that arrives during an outage is a new start on the local share.
async def test_a_late_grant_does_not_exceed_the_local_share(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    late = request("late", 1, owner="a")
    claiming = await sent(a, late)
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 1, owner="a"))
    assert isinstance(local, GrantedClaim)

    await replies.arrive()

    assert await claiming == DeniedClaim(retry="when-signalled")
    assert held_here(a) == 1
    assert members(server) == [claim_id(late)]  # Redis did take it

    a.link.up()
    await clock.advance(PAST_BEAT + BEFORE_BEAT)  # recovery, long before a lease ends
    assert members(server) == [claim_id(request("local", 1, owner="a"))]
    await a.scope.release(local)
    assert members(server) == []


# RDS-010: the refused job starts as soon as the local share has room again, and
# no limit is exceeded on the way.
async def test_a_job_refused_by_a_late_grant_starts_when_a_slot_is_free(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    running: list[str] = []
    started: list[str] = []
    peak = 0
    finish = {"first": asyncio.Event(), "second": asyncio.Event()}

    async def job(name: str) -> None:
        nonlocal peak
        running.append(name)
        started.append(name)
        peak = max(peak, len(running))
        await finish[name].wait()
        running.remove(name)

    async with (
        RateController(1, synchronization=a.scope, clock=clock) as one,
        RateController(1, synchronization=a.scope, clock=clock) as two,
    ):
        try:
            first = asyncio.create_task(one.run(job, "first"))
            await settle()
            await another_call_fails(a)
            second = asyncio.create_task(two.run(job, "second"))
            await settle()
            await replies.arrive()
            assert started == ["second"]

            finish["second"].set()  # still degraded: only the release can wake the other
            await settle()
            assert a.health.snapshot().state == "degraded"
            assert started == ["second", "first"]

            finish["first"].set()
            await asyncio.gather(first, second)
            a.link.up()
            await clock.advance(PAST_BEAT + BEFORE_BEAT)
        finally:
            for done in finish.values():
                done.set()

    assert peak == 1
    assert members(server) == []


# RDS-015: with room in the local share the late grant is kept, and counted.
async def test_a_late_grant_with_room_in_the_share_is_held(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 2, owner="a"))
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 2, owner="a"))

    await replies.arrive()
    late = await claiming

    assert isinstance(late, GrantedClaim) and isinstance(local, GrantedClaim)
    assert isinstance(await a.scope.claim(request("third", 2, owner="a")), DeniedClaim)
    a.link.up()
    await clock.advance(PAST_BEAT + BEFORE_BEAT)
    assert len(members(server)) == 2
    await a.scope.release(late)
    await a.scope.release(local)
    assert members(server) == []


async def test_one_identity_asked_twice_keeps_its_one_late_grant(
    cluster: Cluster, monkeypatch: pytest.MonkeyPatch
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    asked = request("twice", 1, owner="a")
    first, second = await sent(a, asked), await sent(a, asked)
    await another_call_fails(a)

    await replies.arrive()

    assert await first == await second == GrantedClaim(identity=asked.identity)
    assert held_here(a) == 1


# RDS-014: while recovery reconciles, the local share is still the rule.
async def test_a_grant_that_arrives_during_recovery_is_held_to_the_share(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    await clock.advance(BEFORE_BEAT)
    replies = Replies(monkeypatch, a, "claim")
    late = request("late", 1, owner="a")
    claiming = await sent(a, late)
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 1, owner="a"))
    assert isinstance(local, GrantedClaim)
    a.link.up()
    reconciling = a.link.gates["release"] = asyncio.Event()
    await clock.advance(PAST_BEAT)
    assert a.health.snapshot().state == "recovering"

    await replies.arrive()

    assert await claiming == DeniedClaim(retry="when-signalled")
    assert held_here(a) == 1
    woken = asyncio.create_task(a.scope.wait_changed())
    reconciling.set()
    await settle()
    assert a.health.snapshot().state == "healthy" and woken.done()
    assert members(server) == [claim_id(request("local", 1, owner="a"))]
    await a.scope.release(local)
    await clock.advance(6.0)  # the time after a recovery is over
    assert isinstance(await a.scope.claim(request("again", 1, owner="a")), GrantedClaim)


async def test_a_grant_that_arrives_after_recovery_is_held_to_the_share(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    await clock.advance(BEFORE_BEAT)
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 1, owner="a"))
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 1, owner="a"))
    assert isinstance(local, GrantedClaim)
    a.link.up()
    await clock.advance(PAST_BEAT)
    assert a.health.snapshot().state == "healthy"

    await replies.arrive()

    assert await claiming == DeniedClaim(retry="at", retry_in=0.1)
    assert members(server) == [claim_id(request("local", 1, owner="a"))]


# RDS-014: a call that fails after the recovery is no grant, so it adds no job
# while a recovery still allows none to be added.
async def test_a_failure_that_arrives_after_recovery_adds_no_job(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    await cluster.join("b")
    await cluster.beat()  # both know that they have a peer
    await clock.advance(BEFORE_BEAT)
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 2, owner="a"))
    server._keys.clear()  # the data is lost: a recovery that adds no job follows
    await clock.advance(PAST_BEAT)
    assert a.health.snapshot().state == "healthy"

    await replies.arrive(ConnectionError("the reply was lost"))

    assert await claiming == DeniedClaim(retry="at", retry_in=0.1)
    assert held_here(a) == 0 and members(server) == []
    await clock.advance(7.0)
    assert isinstance(await a.scope.claim(request("again", 2, owner="a")), GrantedClaim)


# RDS-015: the group's share and the global ceiling both hold for a late grant.
async def test_a_late_grouped_grant_does_not_exceed_the_ceiling(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 1, owner="a", group="x", global_limit=1))
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 1, owner="a", group="y", global_limit=1))
    assert isinstance(local, GrantedClaim)

    await replies.arrive()

    assert await claiming == DeniedClaim(retry="when-signalled")
    a.link.up()
    await clock.advance(PAST_BEAT + BEFORE_BEAT)
    assert members(server, claim_keys(PREFIX, "s", "x")[1]) == []
    assert len(members(server)) == 1


async def test_a_cancelled_claim_answered_during_an_outage_is_removed(
    cluster: Cluster,
    server: FakeRedisAdapter,
    clock: ManualClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 1, owner="a"))
    claiming.cancel()
    await settle()
    await another_call_fails(a)
    local = await a.scope.claim(request("local", 1, owner="a"))
    assert isinstance(local, GrantedClaim)

    await replies.arrive()

    assert claiming.cancelled() and held_here(a) == 1
    a.link.up()
    await clock.advance(PAST_BEAT + BEFORE_BEAT)
    assert members(server) == [claim_id(request("local", 1, owner="a"))]


async def test_a_claim_answered_while_closing_during_an_outage_is_removed(
    cluster: Cluster,
    server: FakeRedisAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = await cluster.join("a")
    replies = Replies(monkeypatch, a, "claim")
    claiming = await sent(a, request("late", 1, owner="a"))
    await another_call_fails(a)
    a.link.up()
    closing = asyncio.create_task(a.sync.aclose())
    await settle()

    await replies.arrive()
    await closing

    with pytest.raises(ControllerClosedError):
        await claiming
    assert members(server) == []
