"""`LooseRedisSynchronization`: limits divided by the sampled count, no call per item."""

import asyncio
import gc
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from _redis_helpers import (
    HEARTBEAT_EVERY,
    Link,
    healthcheck,
    rate_claim,
    request,
    run_two_borrowers,
)

from limitful import (
    ClaimDecision,
    ControllerClosedError,
    DeniedClaim,
    GrantedClaim,
    SynchronizationRecovered,
    SynchronizationScope,
)
from limitful._synchronization import (
    GROUPED_CAPABILITIES,
    LOOSE_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
    require_capabilities,
)
from limitful.redis import LooseRedisSynchronization, Outage, RedisHealthcheck
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle

RESAMPLE_EVERY = 60.0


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
        self.sync = LooseRedisSynchronization(
            healthcheck=self.health, resample_every=RESAMPLE_EVERY, outage=outage
        )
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

    async def capacity(self, limit: int, **options: Any) -> int:
        """How many claims this instance could hold now, over and above what it holds."""
        before = len(self.held)
        while await self.claim(limit, **options):
            assert len(self.held) <= 1_000, "the share is not finite"
        count = len(self.held) - before
        while len(self.held) > before:
            await self.scope.release(self.held.pop())
        return count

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

    async def sample(self) -> None:
        await self.clock.advance(RESAMPLE_EVERY)


@pytest_asyncio.fixture
async def cluster(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Cluster]:
    built = Cluster(server, clock)
    yield built
    for one in built.instances:
        await one.close()


# RDS-006: two loose instances divide N; their healthy allowances do not sum above N.
# SP-025: after a membership change the total exceeds N only until the next sample.
async def test_two_instances_divide_the_limit(cluster: Cluster, clock: ManualClock) -> None:
    a = await cluster.join("a")
    assert await a.capacity(10) == 10

    b = await cluster.join("b")
    assert await b.capacity(10) == 5
    await clock.advance(RESAMPLE_EVERY - 0.001)
    assert await a.capacity(10) == 10, "the next sample is not due yet"

    await clock.advance(0.001)
    assert await a.capacity(10) == 5
    assert await a.capacity(10) + await b.capacity(10) == 10


@pytest.mark.parametrize(
    ("limit", "names", "shares"),
    [
        (5, "ab", [3, 2]),
        (10, "abc", [4, 3, 3]),
        (2, "abc", [1, 1, 0]),
        (1, "abcd", [1, 0, 0, 0]),
    ],
)
async def test_healthy_shares_add_up_to_the_limit(
    cluster: Cluster, limit: int, names: str, shares: list[int]
) -> None:
    # Joined in reverse, so the remainder follows the id and not the join order.
    built = [await cluster.join(name) for name in reversed(names)]
    await cluster.sample()

    assert [await one.capacity(limit) for one in reversed(built)] == shares


# RDS-025: no command for an individual item, only the healthcheck's.
# SP-024 (provider only): no backend call per item.
async def test_items_cost_no_redis_call(cluster: Cluster) -> None:
    a = await cluster.join("a")
    before = len(a.link.calls)

    for _ in range(50):
        assert await a.claim(100)

    assert len(a.link.calls) == before
    await a.sync.aclose()
    await a.health.aclose()
    assert {name for name, _, _ in a.link.calls} <= {"heartbeat", "leave"}
    cluster.instances.remove(a)


async def test_a_release_frees_the_share_and_wakes_the_waiter(cluster: Cluster) -> None:
    a = await cluster.join("a")
    assert await a.claim(1)
    woken = asyncio.create_task(a.scope.wait_changed())

    assert await a.scope.claim(request(2, 1, owner="a")) == DeniedClaim(retry="when-signalled")
    await settle()
    assert not woken.done()

    await a.scope.release(a.held.pop())
    await a.scope.release(GrantedClaim(identity=request(9, 1).identity))
    await settle()
    assert woken.done()
    assert isinstance(await a.scope.claim(request(3, 1, owner="a")), GrantedClaim)


async def test_a_repeated_claim_counts_once(cluster: Cluster) -> None:
    a = await cluster.join("a")
    for _ in range(2):
        assert isinstance(await a.scope.claim(request(1, 2)), GrantedClaim)

    assert await a.capacity(2) == 1


# The controller of a rate divides it by the count, so the scope must say when it changes.
async def test_a_change_of_membership_is_signalled_at_the_sample(
    cluster: Cluster, clock: ManualClock
) -> None:
    a = await cluster.join("a")
    woken = asyncio.create_task(a.scope.wait_changed())
    await cluster.sample()
    assert not woken.done(), "nothing changed"

    await cluster.join("b")
    await clock.advance(RESAMPLE_EVERY)

    assert woken.done()
    assert a.scope.status().live_instances == 2
    assert a.sync.snapshot().live_instances == 2
    assert a.sync.snapshot().mode == "loose"
    assert a.sync.snapshot().scopes == ("s",)


async def test_waiting_for_a_change_is_a_first_use(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = Instance(server, clock, "a")
    assert built.link.calls == []

    waiting = asyncio.create_task(built.scope.wait_changed())
    await settle()

    assert built.link.count("heartbeat") == 1
    await built.close()
    await waiting
    assert clock.pending_timers == 0


# SP-026 (provider only): each instance enforces its share of the group and the ceiling.
async def test_group_and_global_limits_are_both_divided(cluster: Cluster) -> None:
    a = await cluster.join("a")
    await cluster.join("b")
    await cluster.sample()
    before = len(a.link.calls)

    assert await a.capacity(4, group="x", global_limit=6) == 2
    assert await a.claim(4, group="x", global_limit=6)
    assert await a.claim(4, group="x", global_limit=6)
    assert await a.capacity(4, group="y", global_limit=6) == 1
    assert len([name for name, _, _ in a.link.calls[before:] if name != "heartbeat"]) == 0


async def test_a_loose_instance_keeps_its_last_share_through_an_outage(
    cluster: Cluster, clock: ManualClock, recorder: EventRecorder
) -> None:
    a = await cluster.join("a")
    b = await cluster.join("b")
    await cluster.sample()
    a.sync.subscribe(recorder)
    a.link.down()
    await clock.advance(HEARTBEAT_EVERY)
    await b.close()
    await cluster.sample()

    assert a.scope.status().state == "degraded"
    assert a.scope.status().live_instances == 2
    assert await a.capacity(10) == 5

    woken = asyncio.create_task(a.scope.wait_changed())
    a.link.up()
    await clock.advance(HEARTBEAT_EVERY)

    assert woken.done()
    assert len(recorder.of_type(SynchronizationRecovered)) == 1
    assert await a.capacity(10) == 5, "a live peer may not have rejoined yet"

    woken = asyncio.create_task(a.scope.wait_changed())
    await clock.advance(HEARTBEAT_EVERY)

    assert woken.done()
    assert await a.capacity(10) == 10, "without waiting for the next resample"


# A count the healthcheck learned and the sample has not yet may only shrink the share.
async def test_an_outage_uses_the_newest_count_it_knows(
    cluster: Cluster, clock: ManualClock
) -> None:
    a = await cluster.join("a")
    await cluster.join("b")
    await clock.advance(HEARTBEAT_EVERY)
    a.link.down()
    await clock.advance(HEARTBEAT_EVERY)

    assert await a.capacity(10) == 5
    assert a.scope.status().live_instances == 2


async def test_an_item_that_starts_during_an_outage_uses_the_startup_share(
    cluster: Cluster,
) -> None:
    a = await cluster.join("a", Outage(startup_local_share=2), down=True)

    assert await a.capacity(10) == 2
    assert a.scope.status().live_instances == 1


async def test_the_first_claim_does_not_wait_past_the_backend_timeout(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    link.stalled.add("heartbeat")
    health = healthcheck(link, clock, backend_timeout=30.0, stale=60.0)
    sync = LooseRedisSynchronization(
        healthcheck=health, backend_timeout=0.5, outage=Outage(startup_local_share=1)
    )
    claiming = asyncio.create_task(sync.scope("s").claim(request(1, 10)))
    await clock.advance(0.499)
    assert not claiming.done()

    await clock.advance(0.001)

    assert isinstance(await claiming, GrantedClaim)
    await sync.aclose()
    closing = asyncio.create_task(health.aclose())
    await clock.advance(30.5)
    await closing


async def test_a_rate_claim_is_a_wiring_mistake_and_not_a_grant(cluster: Cluster) -> None:
    a = await cluster.join("a")

    with pytest.raises(ValueError, match="does not yet declare 'atomic-throughput-reservation'"):
        await a.scope.claim(rate_claim())

    assert await a.capacity(1) == 1


# SP-008: repeating an identity returns the original answer, grant or denial.
async def test_a_repeated_denied_claim_stays_denied(cluster: Cluster) -> None:
    a = await cluster.join("a")
    assert await a.claim(1)
    denied = await a.scope.claim(request(50, 1, owner="a"))
    await a.scope.release(a.held.pop())

    assert await a.scope.claim(request(50, 1, owner="a")) == denied
    await a.scope.release(GrantedClaim(identity=request(50, 1, owner="a").identity))
    assert isinstance(await a.scope.claim(request(50, 1, owner="a")), GrantedClaim)


# Two controllers of one process that share a scope share this process's share.
async def test_one_scope_counts_for_every_controller_of_the_process(cluster: Cluster) -> None:
    a = await cluster.join("a")
    await cluster.join("b")
    await cluster.sample()
    first, second = a.sync.scope("s"), a.sync.scope("s")

    decisions = [
        await first.claim(request(1, 4, owner="left")),
        await second.claim(request(2, 4, owner="right")),
        await second.claim(request(3, 4, owner="right")),
    ]

    assert [type(decision) for decision in decisions] == [GrantedClaim, GrantedClaim, DeniedClaim]


async def test_a_claim_denied_before_any_count_was_known_is_woken_by_the_first(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    gate = link.gates["heartbeat"] = asyncio.Event()
    health = healthcheck(link, clock, backend_timeout=30.0, stale=60.0)
    sync = LooseRedisSynchronization(healthcheck=health, outage=Outage(startup_local_share=1))
    scope = sync.scope("s")
    first = asyncio.create_task(scope.claim(request(1, 10)))
    await clock.advance(0.5)
    assert isinstance(await first, GrantedClaim)
    woken = asyncio.create_task(scope.wait_changed())
    assert isinstance(await scope_claim_after_timeout(scope, clock), DeniedClaim)

    gate.set()
    await settle()

    assert woken.done()
    assert isinstance(await scope.claim(request(3, 10)), GrantedClaim)
    await sync.aclose()
    await health.aclose()


async def scope_claim_after_timeout(
    scope: SynchronizationScope, clock: ManualClock
) -> ClaimDecision:
    claiming = asyncio.create_task(scope.claim(request(2, 10)))
    await clock.advance(0.5)
    return await claiming


# SP-020 (provider only): membership and health are what a loose scope declares.
def test_the_loose_scope_declares_membership_and_health(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    sync = LooseRedisSynchronization(healthcheck=healthcheck(server, clock))
    scope = sync.scope("s")

    assert scope.capabilities == LOOSE_CAPABILITIES
    assert scope.status().mode == "loose"
    for needed in (RATE_CAPABILITIES, THROUGHPUT_CAPABILITIES, GROUPED_CAPABILITIES):
        require_capabilities(scope, needed, utility="AController")


async def test_closing_leaves_the_borrowed_healthcheck_open(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = Instance(server, clock, "a")
    await built.start()
    waiting = asyncio.create_task(built.scope.wait_changed())
    assert await built.claim(1)

    await built.sync.aclose()

    await waiting
    await built.scope.wait_changed()
    with pytest.raises(ControllerClosedError):
        await built.scope.claim(request(2, 1))
    with pytest.raises(ControllerClosedError):
        built.sync.scope("t")
    await built.scope.release(built.held.pop())
    await clock.advance(HEARTBEAT_EVERY)
    assert built.link.count("leave") == 0
    await built.health.aclose()
    assert clock.pending_timers == 0


async def test_cancelling_a_claim_before_the_first_heartbeat_holds_nothing(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = Instance(server, clock, "a")
    gate = built.link.gates["heartbeat"] = asyncio.Event()
    claiming = asyncio.create_task(built.scope.claim(request(1, 1)))
    await settle()

    claiming.cancel()
    with pytest.raises(asyncio.CancelledError):
        await claiming
    gate.set()
    await settle()

    assert await built.capacity(1) == 1
    await built.close()


@pytest.mark.parametrize("value", [0.0, -1.0])
def test_the_durations_of_a_loose_provider_must_be_positive(
    clock: ManualClock, server: FakeRedisAdapter, value: float
) -> None:
    health = healthcheck(server, clock)
    with pytest.raises(ValueError, match="resample_every"):
        LooseRedisSynchronization(healthcheck=health, resample_every=value)
    with pytest.raises(ValueError, match="backend_timeout"):
        LooseRedisSynchronization(healthcheck=health, backend_timeout=value)


async def test_a_scope_is_forgotten_once_unheld_and_idle(cluster: Cluster) -> None:
    a = await cluster.join("a")
    held = await a.sync.scope("held").claim(request(1, 1, scope="held", owner="a"))
    assert isinstance(held, GrantedClaim)
    a.sync.scope("idle")
    gc.collect()
    assert "held" in a.sync.snapshot().scopes
    assert "idle" not in a.sync.snapshot().scopes

    await a.sync.scope("held").release(held)
    gc.collect()
    assert "held" not in a.sync.snapshot().scopes


async def test_the_documented_controller_sequence_runs_on_this_scope(cluster: Cluster) -> None:
    a = await cluster.join("a")

    await run_two_borrowers(a.sync.scope("s"))


async def test_a_claim_for_another_scope_is_a_wiring_mistake(cluster: Cluster) -> None:
    a = await cluster.join("a")

    with pytest.raises(ValueError, match="names scope 'other', not 's'"):
        await a.scope.claim(request(1, 1, scope="other"))
