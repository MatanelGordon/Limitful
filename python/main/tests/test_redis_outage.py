"""The outage rule of `RedisSynchronization`: a finite local share, then reconciliation.

Each instance has its own link to one server, so any of them can lose Redis alone.
"""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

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

from limitful import (
    DeniedClaim,
    GrantedClaim,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from limitful.redis import Outage, RedisHealthcheck, RedisSynchronization
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"
MEMBERS = f"{PREFIX}:members"


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


class Instance:
    def __init__(
        self,
        server: FakeRedisAdapter,
        clock: ManualClock,
        name: str,
        outage: Outage | None = None,
    ) -> None:
        self.name = name
        self.link = Link(server, clock=clock)
        self.health: RedisHealthcheck = healthcheck(self.link, clock, instance_id=name)
        self.sync = RedisSynchronization(self.link, healthcheck=self.health, outage=outage)
        self.scope = self.sync.scope("s")
        self.held: list[GrantedClaim] = []
        self._numbers = 0

    async def claim(self, limit: int, **options: Any) -> bool:
        self._numbers += 1
        decision = await self.scope.claim(request(self._numbers, limit, owner=self.name, **options))
        if isinstance(decision, GrantedClaim):
            self.held.append(decision)
            return True
        return False

    async def fill(self, limit: int, **options: Any) -> int:
        """Claim until denied; return how many more were granted."""
        count = 0
        while await self.claim(limit, **options):
            count += 1
            assert count <= 1_000, "the share is not finite"
        return count

    async def release_all(self) -> None:
        while self.held:
            await self.scope.release(self.held.pop())

    async def start(self) -> None:
        await self.health.__aenter__()
        await self.sync.__aenter__()

    async def close(self) -> None:
        self.link.up()
        await self.sync.aclose()
        await self.health.aclose()


class Cluster:
    def __init__(self, server: FakeRedisAdapter, clock: ManualClock) -> None:
        self.server = server
        self.clock = clock
        self.instances: list[Instance] = []

    async def join(
        self, name: str, outage: Outage | None = None, *, down: bool = False
    ) -> Instance:
        built = Instance(self.server, self.clock, name, outage)
        self.instances.append(built)
        if down:
            built.link.down()
        await built.start()
        return built

    async def beat(self) -> None:
        await self.clock.advance(HEARTBEAT_EVERY)


@pytest_asyncio.fixture
async def cluster(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Cluster]:
    built = Cluster(server, clock)
    yield built
    for one in built.instances:
        await one.close()


async def trio(cluster: Cluster) -> tuple[Instance, Instance, Instance]:
    a, b, c = [await cluster.join(name) for name in "abc"]
    await cluster.beat()
    return a, b, c


# RDS-010 (provider only): while the adapter fails, only a finite local share is used.
# SP-018 (provider only): admission goes on, on the last budget over the last count.
# SP-030: an accurate synchronizer continues on the loose local share.
async def test_losing_redis_leaves_a_finite_local_share(cluster: Cluster) -> None:
    a, b, c = await trio(cluster)
    for one in (a, b, c):
        one.link.down()

    granted = [await one.fill(9) for one in (a, b, c)]

    assert granted == [3, 3, 3]
    assert isinstance(await a.scope.claim(request(100, 9, owner="a")), DeniedClaim)


async def test_a_local_denial_waits_to_be_signalled(cluster: Cluster) -> None:
    a = await cluster.join("a")
    a.link.down()
    await a.fill(1)

    decision = await a.scope.claim(request(100, 1, owner="a"))
    woken = asyncio.create_task(a.scope.wait_changed())
    await settle()
    assert decision == DeniedClaim(retry="when-signalled")
    assert not woken.done()

    await a.release_all()
    await settle()
    assert woken.done()


# RDS-011: the last sampled count divides the allowance, and degradation is observable.
# SP-011: a degraded share is reported as degraded.
# SP-010: healthy, degraded and recovered are observable.
async def test_degradation_is_observable_on_the_provider_and_the_scope(
    cluster: Cluster, recorder: EventRecorder
) -> None:
    a, _, _ = await trio(cluster)
    a.sync.subscribe(recorder)
    woken = asyncio.create_task(a.scope.wait_changed())
    a.link.down()
    await cluster.beat()
    await settle()

    assert woken.done()
    assert a.scope.status().state == "degraded"
    assert a.scope.status().live_instances == 3
    assert a.sync.snapshot().state == "degraded"
    assert [(e.source, e.live_instances) for e in recorder.of_type(SynchronizationDegraded)] == [
        (a.sync.name, 3)
    ]

    a.link.up()
    await cluster.beat()

    assert a.scope.status().state == "healthy"
    assert len(recorder.of_type(SynchronizationRecovered)) == 1


# RDS-012: a newly appearing worker adds no capacity while degraded.
async def test_a_new_worker_adds_no_capacity_during_an_outage(cluster: Cluster) -> None:
    a = await cluster.join("a")
    b = await cluster.join("b")
    await cluster.beat()
    a.link.down()
    assert await a.fill(8) == 4

    await cluster.join("z")
    await cluster.beat()

    assert await a.fill(8) == 0
    assert a.scope.status().live_instances == 2
    del b


async def partly_degraded(cluster: Cluster, name: str) -> Instance:
    """An instance whose heartbeat answers but whose reconciliation keeps failing."""
    built = await cluster.join(name)
    assert await built.claim(100)
    return built


# RDS-013: a removal may reduce the share, and it never grows again while degraded.
async def test_the_share_never_grows_while_degraded(cluster: Cluster) -> None:
    a = await partly_degraded(cluster, "a")
    b = await cluster.join("b")
    c = await cluster.join("c")
    await cluster.beat()
    a.link.failing = {"extend", "claim", "release"}
    await cluster.beat()
    assert a.scope.status().state == "degraded"
    assert a.scope.status().live_instances == 3

    await b.close()
    await cluster.beat()
    assert a.scope.status().live_instances == 3, "a removal must not raise the share"

    d = await cluster.join("d")
    e = await cluster.join("e")
    await cluster.beat()
    assert a.scope.status().live_instances == 4, "more members may only reduce it"

    await d.close()
    await e.close()
    await cluster.beat()
    assert a.scope.status().live_instances == 4
    assert await a.fill(12) == 2, "3 of 12, and 1 already held"
    del c


# RDS-014: sampling and reconciliation finish before the share re-normalizes upward.
# SP-012: recovery reconciles before capacity may increase.
async def test_the_share_grows_only_after_reconciliation(
    cluster: Cluster, recorder: EventRecorder
) -> None:
    a, b, c = await trio(cluster)
    a.sync.subscribe(recorder)
    assert await a.claim(9)
    a.link.down()
    await cluster.beat()
    await b.close()
    await c.close()
    assert await a.fill(9) == 2

    a.link.up()
    gate = a.link.gates["extend"] = asyncio.Event()
    await cluster.beat()

    assert a.scope.status().state == "recovering"
    assert a.scope.status().live_instances == 3
    assert await a.fill(9) == 0
    assert recorder.of_type(SynchronizationRecovered) == []

    gate.set()
    await settle()

    assert a.scope.status().state == "healthy"
    assert len(recorder.of_type(SynchronizationRecovered)) == 1
    assert a.scope.status().live_instances == 3, "live peers may not have rejoined yet"

    await cluster.beat()

    assert a.scope.status().live_instances == 1
    assert await a.fill(9) == 6


# RDS-015: the overshoot is bounded by how membership drifted during the outage.
async def test_the_overshoot_of_an_outage_is_bounded(
    cluster: Cluster, server: FakeRedisAdapter
) -> None:
    a, b, c = await trio(cluster)
    for one in (a, b, c):
        one.link.down()
    await cluster.beat()
    d = await cluster.join("d", Outage(startup_local_share=2), down=True)

    total = sum([await one.fill(9) for one in (a, b, c, d)])

    assert total == 9 + 2

    for one in (a, b, c, d):
        one.link.up()
    await cluster.beat()

    assert len(entries(server, CLAIMS)) == total, "what runs is counted, even above N"
    assert [await one.fill(9) for one in (a, b, c, d)] == [0, 0, 0, 0]


# SP-021: an instance that starts during an outage uses the provider's default limit...
async def test_a_start_during_an_outage_uses_the_startup_share(cluster: Cluster) -> None:
    a = await cluster.join("a", Outage(startup_local_share=2), down=True)

    assert a.scope.status().state == "degraded"
    assert await a.fill(10) == 2


# SP-021: ... or the utility's own limit when none is set.
async def test_a_start_during_an_outage_falls_back_to_the_utility_limit(cluster: Cluster) -> None:
    a = await cluster.join("a", down=True)

    assert await a.fill(4) == 4
    assert await a.claim(4) is False


async def test_the_startup_share_never_exceeds_the_limit(cluster: Cluster) -> None:
    a = await cluster.join("a", Outage(startup_local_share=50), down=True)

    assert await a.fill(3) == 3


# A share is at least one: no degraded instance fails closed (D-199).
async def test_a_degraded_instance_always_has_a_share_of_one(cluster: Cluster) -> None:
    a, b, c = await trio(cluster)
    for one in (a, b, c):
        one.link.down()

    assert [await one.fill(2) for one in (a, b, c)] == [1, 1, 1]


# SP-032: a claim that takes longer than 500 ms marks Redis down and the item proceeds.
# SP-034 (provider only): it is granted from the local share and its claim is reconciled
# once after recovery.
async def test_a_claim_that_times_out_proceeds_and_is_reconciled(
    cluster: Cluster, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    a = await cluster.join("a")
    a.link.losing.add("claim")
    claiming = asyncio.create_task(a.claim(5))
    await clock.advance(0.499)
    assert not claiming.done()

    await clock.advance(0.001)

    assert await claiming is True
    assert a.scope.status().state == "degraded"
    assert len(entries(server, CLAIMS)) == 1, "Redis had committed it"

    a.link.up()
    await cluster.beat()

    assert a.scope.status().state == "healthy"
    assert len(entries(server, CLAIMS)) == 1
    await a.release_all()
    assert entries(server, CLAIMS) == {}


async def test_an_uncertain_claim_that_is_denied_locally_is_removed_after_recovery(
    cluster: Cluster, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    a = await cluster.join("a")
    b = await cluster.join("b")
    await cluster.beat()
    assert await a.claim(2)
    a.link.losing.add("claim")
    claiming = asyncio.create_task(a.claim(2))
    await clock.advance(0.5)

    assert await claiming is False
    assert len(entries(server, CLAIMS)) == 2

    a.link.up()
    await cluster.beat()

    assert len(entries(server, CLAIMS)) == 1
    del b


async def test_releases_made_during_an_outage_reach_redis_after_recovery(
    cluster: Cluster, server: FakeRedisAdapter
) -> None:
    a = await cluster.join("a")
    await a.fill(3)
    a.link.down()
    await cluster.beat()
    await a.release_all()
    attempted = a.link.count("release")
    assert await a.fill(3) == 3
    await a.release_all()
    assert len(entries(server, CLAIMS)) == 3
    assert a.link.count("release") == attempted == 0

    a.link.up()
    await cluster.beat()

    assert entries(server, CLAIMS) == {}


async def test_a_release_that_fails_degrades_and_is_retried(
    cluster: Cluster, server: FakeRedisAdapter
) -> None:
    a = await cluster.join("a")
    assert await a.claim(3)
    a.link.failing = {"release"}

    await a.release_all()

    assert a.scope.status().state == "degraded"
    a.link.up()
    await cluster.beat()
    assert entries(server, CLAIMS) == {}
    assert a.scope.status().state == "healthy"


async def test_a_failed_reconciliation_keeps_the_provider_degraded(
    cluster: Cluster, recorder: EventRecorder
) -> None:
    a = await cluster.join("a")
    a.sync.subscribe(recorder)
    assert await a.claim(3)
    a.link.failing = {"extend"}

    await cluster.beat()
    await cluster.beat()

    assert a.scope.status().state == "degraded"
    assert len(recorder.of_type(SynchronizationDegraded)) == 1
    assert recorder.of_type(SynchronizationRecovered) == []


# SP-030: after recovery it returns to per-item claims.
async def test_per_item_claims_resume_after_recovery(cluster: Cluster) -> None:
    a = await cluster.join("a")
    a.link.down()
    await cluster.beat()
    assert await a.claim(5)
    during = a.link.count("claim")

    a.link.up()
    await cluster.beat()
    assert await a.claim(5)

    assert during == 0
    assert a.link.count("claim") == 1


async def test_a_grouped_limit_is_divided_while_degraded(cluster: Cluster) -> None:
    a = await cluster.join("a")
    b = await cluster.join("b")
    await cluster.beat()
    a.link.down()

    assert await a.fill(4, group="x", global_limit=6) == 2
    assert await a.fill(4, group="y", global_limit=6) == 1
    del b


async def test_closing_during_an_outage_finishes_within_the_backend_timeout(
    cluster: Cluster, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    a = await cluster.join("a")
    await a.fill(3)
    await a.scope.claim(request(100, 9, scope="s", owner="a"))
    a.link.stalled.update({"release", "leave", "heartbeat", "extend"})

    closing = asyncio.create_task(a.sync.aclose())
    await clock.advance(0.5)
    assert closing.done()
    await closing

    closing = asyncio.create_task(a.health.aclose())
    await clock.advance(1.0)
    assert closing.done()
    await closing
    cluster.instances.remove(a)
    assert clock.pending_timers == 0
    assert loop_errors == []


def test_only_the_frozen_policy_is_defined() -> None:
    build: Any = Outage
    with pytest.raises(ValueError, match="frozen"):
        build(membership="non-frozen")
    with pytest.raises(ValueError, match="startup_local_share"):
        Outage(startup_local_share=0)
    assert Outage().membership == "frozen"
    assert Outage().startup_local_share is None


async def test_a_peer_that_dies_during_an_outage_is_forgotten_after_recovery(
    cluster: Cluster, clock: ManualClock
) -> None:
    a, b, c = await trio(cluster)
    for one in (a, b):
        one.link.down()
    c.link.down()
    await clock.advance(STALE_AFTER + HEARTBEAT_EVERY)

    a.link.up()
    b.link.up()
    await cluster.beat()

    # Every member looked dead to the first one back, which is why the count waits.
    assert a.scope.status().state == "healthy"
    assert a.scope.status().live_instances == 3
    assert b.scope.status().live_instances == 3

    await cluster.beat()

    assert a.scope.status().live_instances == 2
    assert b.scope.status().live_instances == 2
