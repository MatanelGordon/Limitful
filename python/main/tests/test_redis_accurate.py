"""`RedisSynchronization` while Redis answers: atomic claims, releases and cleanup."""

import asyncio
import contextlib
import gc
import re
from collections.abc import AsyncIterator
from dataclasses import dataclass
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
    rate_claim,
    request,
    run_two_borrowers,
)

from limitful import (
    ControllerClosedError,
    DeniedClaim,
    GrantedClaim,
)
from limitful._redis._scripts import SCRIPTS
from limitful._synchronization import (
    GROUPED_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
    require_capabilities,
)
from limitful.redis import RedisHealthcheck, RedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


@dataclass
class Instance:
    link: Link
    health: RedisHealthcheck
    sync: RedisSynchronization


def instance(server: FakeRedisAdapter, clock: ManualClock, name: str) -> Instance:
    link = Link(server, clock=clock)
    health = healthcheck(link, clock, instance_id=name)
    return Instance(link, health, RedisSynchronization(link, healthcheck=health))


@contextlib.asynccontextmanager
async def running(
    server: FakeRedisAdapter, clock: ManualClock, name: str
) -> AsyncIterator[Instance]:
    built = instance(server, clock, name)
    async with built.health, built.sync:
        yield built


@pytest_asyncio.fixture
async def first(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Instance]:
    async with running(server, clock, "one") as built:
        yield built


@pytest_asyncio.fixture
async def second(server: FakeRedisAdapter, clock: ManualClock) -> AsyncIterator[Instance]:
    async with running(server, clock, "two") as built:
        yield built


def holders(server: FakeRedisAdapter, key: str = CLAIMS) -> list[str]:
    return sorted(entries(server, key))


def granted(decision: object) -> GrantedClaim:
    assert isinstance(decision, GrantedClaim)
    return decision


def test_the_private_healthcheck_takes_the_same_options(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    sync = RedisSynchronization(
        server,
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        clock=clock,
    )

    assert sync.snapshot().state == "healthy"
    with pytest.raises(ValueError, match="at least 60.5"):
        RedisSynchronization(server, key_prefix=PREFIX, heartbeat_every=30.0, stale_after=20.0)


def test_a_healthcheck_or_its_options_must_be_given_but_not_both(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    build: Any = RedisSynchronization
    with pytest.raises(TypeError, match="key_prefix"):
        build(server)
    with pytest.raises(TypeError, match="healthcheck"):
        build(server, healthcheck=healthcheck(server, clock), key_prefix=PREFIX)


async def test_an_owned_healthcheck_is_entered_and_closed_with_the_provider(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    sync = RedisSynchronization(
        server,
        key_prefix=PREFIX,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        instance_id="owned",
        clock=clock,
    )
    async with sync:
        assert list(entries(server, f"{PREFIX}:members")) == ["owned"]

    assert server.stored_keys() == []
    assert clock.pending_timers == 0


async def test_a_borrowed_healthcheck_is_left_open(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with healthcheck(server, clock, instance_id="a") as health:
        async with RedisSynchronization(server, healthcheck=health, clock=clock):
            pass

        assert list(entries(server, f"{PREFIX}:members")) == ["a"]


async def test_the_first_claim_starts_the_healthcheck(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = instance(server, clock, "a")
    assert built.link.calls == []

    granted(await built.sync.scope("s").claim(request(1, 1)))

    assert list(entries(server, f"{PREFIX}:members")) == ["a"]
    await built.sync.aclose()
    await built.health.aclose()


# RDS-022: one atomic script checks the claim count against the limit and adds the id.
# SP-029: the total in flight across instances never exceeds N.
async def test_two_instances_never_hold_more_than_the_limit(
    first: Instance, second: Instance, server: FakeRedisAdapter
) -> None:
    decisions = await asyncio.gather(
        *(first.sync.scope("s").claim(request(n, 3, owner="one")) for n in range(4)),
        *(second.sync.scope("s").claim(request(n, 3, owner="two")) for n in range(4)),
    )

    assert sum(isinstance(decision, GrantedClaim) for decision in decisions) == 3
    assert len(holders(server)) == 3
    assert first.link.count("claim") == 4
    assert {name for name, _, _ in first.link.calls} == {"heartbeat", "claim"}


# SP-027 (provider only): a denied item is told when to ask again.
async def test_a_denied_claim_asks_again_soon_and_wakes_on_a_local_release(
    first: Instance,
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    woken = asyncio.create_task(scope.wait_changed())

    assert await scope.claim(request(2, 1)) == DeniedClaim(retry="at", retry_in=0.1)
    await settle()
    assert not woken.done()

    await scope.release(held)
    await settle()
    assert woken.done()
    granted(await scope.claim(request(3, 1)))


# A release between the denial and the wait must not be lost.
async def test_wait_changed_counts_releases_from_the_moment_it_is_called(
    first: Instance,
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    waiting = scope.wait_changed()
    await scope.release(held)

    await waiting


# SP-006: repeating a claim with the same identity creates one authoritative entry.
async def test_repeating_a_claim_counts_once(first: Instance, server: FakeRedisAdapter) -> None:
    scope = first.sync.scope("s")
    granted(await scope.claim(request(1, 2)))
    granted(await scope.claim(request(1, 2)))

    assert len(holders(server)) == 1
    assert first.link.count("claim") == 1
    granted(await scope.claim(request(2, 2)))


# RDS-023: releasing removes the id; repeating the release is harmless.
# RDS-003: a repeated remove is idempotent.
async def test_releasing_twice_frees_one_slot_once(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 2)))
    granted(await scope.claim(request(2, 2)))

    await scope.release(held)
    await scope.release(held)

    assert holders(server) == ["one|s:i1:c:job-2:0"]


# SP-007 / RDS-005: a release never removes another owner's claim.
async def test_releasing_a_claim_of_another_instance_does_nothing(
    first: Instance, second: Instance, server: FakeRedisAdapter
) -> None:
    held = granted(await first.sync.scope("s").claim(request(1, 1, owner="one")))

    await second.sync.scope("s").release(held)

    assert holders(server) == ["one|s:one:c:job-1:0"]


# SP-009: distinct scopes share no claims or limits.
async def test_two_scopes_are_two_limits(first: Instance, server: FakeRedisAdapter) -> None:
    granted(await first.sync.scope("a").claim(request(1, 1, scope="a")))
    granted(await first.sync.scope("b").claim(request(1, 1, scope="b")))

    assert len(holders(server, f"{PREFIX}:claims:a")) == 1
    assert len(holders(server, f"{PREFIX}:claims:b")) == 1
    assert first.sync.scope("a") is first.sync.scope("a")
    assert first.sync.snapshot().scopes == ("a", "b")


def hash_tag(key: str) -> str:
    """The part of a key that Redis Cluster hashes to pick its slot."""
    match = re.search(r"\{([^}]+)\}", key)
    return key if match is None else match.group(1)


# The grouped claim behind the deferred RDS-026: group and ceiling in one script.
async def test_a_grouped_claim_checks_the_group_and_the_ceiling_together(
    first: Instance, second: Instance
) -> None:
    ask = first.sync.scope("s").claim
    held = granted(await ask(request(1, 1, group="x", global_limit=2)))
    assert isinstance(await ask(request(2, 1, group="x", global_limit=2)), DeniedClaim)
    other = second.sync.scope("s").claim
    granted(await other(request(3, 2, group="y", global_limit=2, owner="two")))
    assert isinstance(
        await other(request(4, 2, group="y", global_limit=2, owner="two")), DeniedClaim
    )

    await first.sync.scope("s").release(held)

    granted(await ask(request(5, 1, group="x", global_limit=2)))


# The same ceiling counts claims with and without a group.
async def test_a_claim_without_a_group_counts_toward_the_same_ceiling(first: Instance) -> None:
    ask = first.sync.scope("s").claim
    granted(await ask(request(1, 5, global_limit=2)))
    granted(await ask(request(2, 5, group="x", global_limit=2)))

    assert isinstance(await ask(request(3, 5, global_limit=2)), DeniedClaim)
    assert isinstance(await ask(request(4, 5, group="y", global_limit=2)), DeniedClaim)
    assert isinstance(await ask(request(5, 2)), DeniedClaim)


# RDS-016: every key carries the configured prefix.
# RDS-017: single-key operations have no hash tag; multi-key operations use co-located keys.
async def test_keys_carry_the_prefix_and_only_multi_key_calls_are_tagged(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("a{b}")
    plain = granted(await scope.claim(request(1, 9, scope="a{b}")))
    grouped = granted(await scope.claim(request(2, 9, scope="a{b}", group="g{1}", global_limit=9)))
    await scope.release(plain)
    await scope.release(grouped)
    granted(await scope.claim(request(3, 9, scope="a{b}", group="g{1}", global_limit=9)))

    assert all(key.startswith(PREFIX) for key in server.stored_keys())
    assert len(server.stored_keys()) == 3
    for _, keys, _ in first.link.calls:
        assert all(key.startswith(PREFIX) for key in keys)
        if len(keys) == 1:
            assert "{" not in keys[0]
        else:
            assert len({hash_tag(key) for key in keys}) == 1
    assert any(len(keys) == 2 for _, keys, _ in first.link.calls)


# RDS-004: no increment or decrement command exists in any script.
def test_no_script_increments_or_decrements() -> None:
    commands = {
        command.upper()
        for script in SCRIPTS
        for command in re.findall(r"redis\.call\('(\w+)'", script.source)
    }

    assert commands
    assert not [command for command in commands if "INCR" in command or "DECR" in command]


# RDS-024: peer cleanup removes a dead instance's claims.
# SP-022: and everything else it owned.
async def test_a_dead_instance_loses_its_claims(
    first: Instance, second: Instance, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    granted(await first.sync.scope("s").claim(request(1, 1, owner="one")))
    first.link.down()
    denied = await second.sync.scope("s").claim(request(2, 1, owner="two"))
    assert isinstance(denied, DeniedClaim)

    await clock.advance(STALE_AFTER + HEARTBEAT_EVERY)

    granted(await second.sync.scope("s").claim(request(3, 1, owner="two")))
    assert holders(server) == ["two|s:two:c:job-3:0"]
    assert list(entries(server, f"{PREFIX}:members")) == ["two"]


async def test_a_heartbeat_keeps_the_claims_of_long_jobs(
    first: Instance, second: Instance, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    granted(await first.sync.scope("s").claim(request(1, 2, owner="one")))
    granted(
        await first.sync.scope("s").claim(request(2, 2, owner="one", group="x", global_limit=2))
    )

    await clock.advance(STALE_AFTER * 5)

    assert len(holders(server)) == 2
    denied = await second.sync.scope("s").claim(request(3, 2, owner="two"))
    assert isinstance(denied, DeniedClaim)


async def test_a_lease_released_while_it_was_being_extended_is_removed(
    first: Instance, server: FakeRedisAdapter, clock: ManualClock
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    gate = first.link.gates["extend"] = asyncio.Event()
    await clock.advance(HEARTBEAT_EVERY)
    assert first.link.count("extend") == 1

    await scope.release(held)
    gate.set()
    await settle()

    assert holders(server) == []


async def test_cancelling_a_claim_in_flight_leaves_nothing_behind(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("s")
    gate = first.link.gates["claim"] = asyncio.Event()
    claiming = asyncio.create_task(scope.claim(request(1, 1)))
    await settle()

    claiming.cancel()
    with pytest.raises(asyncio.CancelledError):
        await claiming
    gate.set()
    await settle()

    assert first.link.count("claim") == 1
    assert holders(server) == []
    granted(await scope.claim(request(2, 1)))


async def test_cancelling_a_claim_after_redis_granted_it_gives_it_back(
    first: Instance, server: FakeRedisAdapter
) -> None:
    class Answering(Link):
        target: "asyncio.Task[object] | None" = None

        async def evalsha_or_eval(self, script: str, sha1: str, keys: Any, args: Any, /) -> object:
            reply = await super().evalsha_or_eval(script, sha1, keys, args)
            if self.target is not None and self.calls[-1][0] == "claim":
                self.target.cancel()
            return reply

    link = Answering(server, clock=first.link.clock)
    async with RedisSynchronization(link, healthcheck=first.health) as sync:
        scope = sync.scope("s")
        link.target = claiming = asyncio.create_task(scope.claim(request(1, 1)))

        with pytest.raises(asyncio.CancelledError):
            await claiming
        link.target = None
        await settle()

        assert holders(server) == []


# SP-008: an identity is reused to retry an uncertain claim, even at once.
async def test_retrying_a_cancelled_claim_at_once_keeps_what_it_is_granted(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("s")
    gate = first.link.gates["claim"] = asyncio.Event()
    claiming = asyncio.create_task(scope.claim(request(1, 1)))
    await settle()
    claiming.cancel()
    retrying = asyncio.create_task(scope.claim(request(1, 1)))
    await settle()

    gate.set()
    held = granted(await retrying)
    await settle()

    assert claiming.cancelled()
    assert holders(server) == ["one|s:i1:c:job-1:0"]
    await scope.release(held)
    assert holders(server) == []


async def test_cancelling_a_claim_before_the_first_heartbeat_sends_nothing(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = instance(server, clock, "a")
    gate = built.link.gates["heartbeat"] = asyncio.Event()
    claiming = asyncio.create_task(built.sync.scope("s").claim(request(1, 1)))
    await settle()

    claiming.cancel()
    with pytest.raises(asyncio.CancelledError):
        await claiming
    gate.set()
    await settle()

    assert built.link.count("claim") == 0
    await built.sync.aclose()
    await built.health.aclose()


async def test_cancelling_a_release_does_not_lose_it(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    gate = first.link.gates["release"] = asyncio.Event()
    releasing = asyncio.create_task(scope.release(held))
    await settle()

    releasing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await releasing
    gate.set()
    await settle()

    assert holders(server) == []


# RDS-009: a clean shutdown removes this instance's claims before it returns.
async def test_closing_releases_every_held_claim(
    clock: ManualClock, server: FakeRedisAdapter, second: Instance
) -> None:
    built = instance(server, clock, "one")
    async with built.health, built.sync:
        granted(await built.sync.scope("s").claim(request(1, 3, owner="one")))
        granted(await built.sync.scope("s").claim(request(2, 3, owner="one")))
        granted(await second.sync.scope("s").claim(request(3, 3, owner="two")))

    assert holders(server) == ["two|s:two:c:job-3:0"]


async def test_closing_while_a_claim_is_in_flight_fails_it_and_leaves_nothing(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    built = instance(server, clock, "one")
    scope = built.sync.scope("s")
    await built.health.__aenter__()
    gate = built.link.gates["claim"] = asyncio.Event()
    claiming = asyncio.create_task(scope.claim(request(1, 1)))
    await settle()

    closing = asyncio.create_task(built.sync.aclose())
    await settle()
    assert not closing.done()
    gate.set()
    await closing

    with pytest.raises(ControllerClosedError):
        await claiming
    assert holders(server) == []
    await built.health.aclose()


async def test_a_closed_provider_refuses_claims_and_scopes_and_ignores_releases(
    first: Instance,
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    waiting = asyncio.create_task(scope.wait_changed())
    await first.sync.aclose()

    with pytest.raises(ControllerClosedError):
        await scope.claim(request(2, 1))
    with pytest.raises(ControllerClosedError):
        first.sync.scope("t")
    await waiting
    await scope.wait_changed()
    calls = len(first.link.calls)
    await scope.release(held)
    assert len(first.link.calls) == calls


@pytest.mark.parametrize("name", ["", 3])
def test_a_scope_needs_a_name(clock: ManualClock, server: FakeRedisAdapter, name: Any) -> None:
    sync = RedisSynchronization(server, healthcheck=healthcheck(server, clock))

    with pytest.raises((TypeError, ValueError)):
        sync.scope(name)


# D-116: never silently ignore an option you do not support.
async def test_a_weighted_claim_is_refused(first: Instance) -> None:
    with pytest.raises(ValueError, match="cost"):
        await first.sync.scope("s").claim(request(1, 5, cost=2))
    with pytest.raises(ValueError, match="limit"):
        await first.sync.scope("s").claim(request(1, -1))


async def test_a_rate_claim_is_a_wiring_mistake_and_not_an_outage(
    first: Instance,
) -> None:
    with pytest.raises(ValueError, match="does not yet declare 'atomic-throughput-reservation'"):
        await first.sync.scope("s").claim(rate_claim())

    assert first.link.count("claim") == 0
    assert first.sync.snapshot().state == "healthy"


# SP-008: repeating an identity returns the original answer, grant or denial.
async def test_a_repeated_denied_claim_stays_denied_without_asking(first: Instance) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    denied = await scope.claim(request(2, 1))
    await scope.release(held)

    assert await scope.claim(request(2, 1)) == denied
    assert first.link.count("claim") == 2
    granted(await scope.claim(request(3, 1)))


async def test_releasing_a_denied_or_unknown_identity_is_harmless(
    first: Instance, server: FakeRedisAdapter
) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(1, 1)))
    await scope.claim(request(2, 1))

    for number in (2, 2, 9):
        await scope.release(GrantedClaim(identity=request(number, 1).identity))

    assert holders(server) == ["one|s:i1:c:job-1:0"]
    await scope.release(held)
    await scope.release(held)
    assert holders(server) == []


async def test_the_memory_of_denials_is_bounded(first: Instance) -> None:
    scope = first.sync.scope("s")
    held = granted(await scope.claim(request(0, 1)))
    for number in range(1, 1_100):
        await scope.claim(request(number, 1))
    await scope.release(held)

    assert isinstance(await scope.claim(request(1_099, 1)), DeniedClaim)
    granted(await scope.claim(request(1, 1)))


# SP-003 / SP-004 / SP-020 (provider only): the declaration is explicit.
# SP-013 (provider only): no throughput reservation, so a ThroughputController is rejected.
def test_the_scope_declares_concurrency_and_no_rate(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    sync = RedisSynchronization(server, healthcheck=healthcheck(server, clock))
    scope = sync.scope("s")

    require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")
    require_capabilities(scope, GROUPED_CAPABILITIES, utility="GroupedRateController")
    with pytest.raises(ValueError, match="'atomic-throughput-reservation'"):
        require_capabilities(scope, THROUGHPUT_CAPABILITIES, utility="ThroughputController")
    assert scope.name == "s"
    assert scope.status().mode == "accurate"
    assert sync.snapshot().mode == "accurate"


# SP-031: two synchronizers share one healthcheck, one heartbeat, one member.
async def test_two_synchronizers_share_one_healthcheck(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    async with (
        healthcheck(link, clock, instance_id="a") as health,
        RedisSynchronization(link, healthcheck=health) as left,
        RedisSynchronization(link, healthcheck=health) as right,
    ):
        before = link.count("heartbeat")
        await clock.advance(HEARTBEAT_EVERY)

        assert link.count("heartbeat") == before + 1
        assert list(entries(server, f"{PREFIX}:members")) == ["a"]
        assert left.snapshot().live_instances == right.snapshot().live_instances == 1


# Per-tenant scope names must not pile up in a long-running process.
async def test_a_scope_is_forgotten_once_unheld_and_idle(
    first: Instance, server: FakeRedisAdapter
) -> None:
    held = granted(await first.sync.scope("a").claim(request(1, 1, scope="a")))
    first.sync.scope("b")
    gc.collect()
    assert first.sync.snapshot().scopes == ("a",)

    gate = first.link.gates["release"] = asyncio.Event()
    releasing = asyncio.create_task(first.sync.scope("a").release(held))
    await settle()
    gc.collect()
    assert first.sync.snapshot().scopes == ("a",), "its removal has not been answered"

    gate.set()
    await releasing
    await settle()
    gc.collect()
    assert first.sync.snapshot().scopes == ()
    assert holders(server, CLAIMS.removesuffix("s") + "a") == []


async def test_a_claim_for_another_scope_is_a_wiring_mistake(first: Instance) -> None:
    with pytest.raises(ValueError, match="names scope 'other', not 's'"):
        await first.sync.scope("s").claim(request(1, 1, scope="other"))

    assert first.link.count("claim") == 0


async def test_the_documented_controller_sequence_runs_on_this_scope(
    first: Instance, server: FakeRedisAdapter
) -> None:
    await run_two_borrowers(first.sync.scope("s"))

    assert holders(server) == []
