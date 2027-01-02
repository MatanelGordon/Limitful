"""`InMemorySynchronization`: claims, releases and the wait for a change."""

import asyncio
from typing import Any

import pytest

from limitful import (
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    InMemorySynchronization,
    ProviderSnapshot,
    ScopeStatus,
    SlidingWindow,
    SynchronizationClaim,
    SynchronizationProvider,
    SynchronizationScope,
    ThroughputRule,
)
from limitful._synchronization import (
    GROUPED_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
    require_capabilities,
)
from limitful.testing import settle


def identity(job: str, *, scope: str = "s", incarnation: str = "i-1") -> ClaimIdentity:
    return ClaimIdentity(
        scope=scope,
        instance_incarnation=incarnation,
        controller="c",
        job_id=job,
        reservation=0,
    )


async def claim(
    scope: SynchronizationScope,
    job: str,
    *,
    limit: int = 1,
    cost: int = 1,
    group: str | None = None,
    global_limit: int | None = None,
    incarnation: str = "i-1",
) -> ClaimDecision:
    return await scope.claim(
        SynchronizationClaim(
            identity=identity(job, scope=scope.name, incarnation=incarnation),
            limit=limit,
            cost=cost,
            group=group,
            global_limit=global_limit,
        )
    )


async def granted(scope: SynchronizationScope, job: str, **claim_fields: Any) -> bool:
    return isinstance(await claim(scope, job, **claim_fields), GrantedClaim)


async def release(scope: SynchronizationScope, job: str, *, incarnation: str = "i-1") -> None:
    await scope.release(
        GrantedClaim(identity=identity(job, scope=scope.name, incarnation=incarnation))
    )


def a_scope(name: str = "s") -> SynchronizationScope:
    return InMemorySynchronization().scope(name)


async def test_grants_up_to_the_limit_and_then_denies_until_a_change() -> None:
    scope = a_scope()

    first = await claim(scope, "a", limit=2)
    second = await claim(scope, "b", limit=2)
    third = await claim(scope, "c", limit=2)

    assert first == GrantedClaim(identity=identity("a"))
    assert isinstance(second, GrantedClaim)
    assert third == DeniedClaim(retry="when-signalled")


async def test_a_denial_is_not_remembered() -> None:
    scope = a_scope()
    assert await granted(scope, "a")
    assert not await granted(scope, "b")

    await release(scope, "a")

    assert await granted(scope, "b")


# SP-006 (claims; membership with Redis): one identity creates one entry.
async def test_repeating_a_claim_counts_it_once() -> None:
    scope = a_scope()

    assert await granted(scope, "a", limit=2)
    assert await granted(scope, "a", limit=2)

    assert await granted(scope, "b", limit=2)
    assert not await granted(scope, "c", limit=2)


async def test_repeating_a_granted_claim_is_granted_even_when_the_scope_is_full() -> None:
    scope = a_scope()
    assert await granted(scope, "a")

    assert await granted(scope, "a")


# SP-007: a repeated release does nothing and cannot free another owner's claim.
async def test_releasing_twice_frees_one_claim_only() -> None:
    scope = a_scope()
    assert await granted(scope, "a", limit=2)
    assert await granted(scope, "b", limit=2)

    await release(scope, "a")
    await release(scope, "a")

    assert await granted(scope, "c", limit=2)
    assert not await granted(scope, "d", limit=2)


# SP-007: the same job id from another instance is another owner.
async def test_releasing_cannot_free_another_instances_claim() -> None:
    scope = a_scope()
    assert await granted(scope, "a", incarnation="i-1")

    await release(scope, "a", incarnation="i-2")

    assert not await granted(scope, "b")


# SP-009: two scopes share no claims and no limits. Left for the Redis provider, which
# has them: configuration epochs and membership per scope.
async def test_two_scopes_never_share_a_count_or_a_limit() -> None:
    provider = InMemorySynchronization()
    charges, refunds = provider.scope("charge"), provider.scope("refund")

    assert await granted(charges, "a", limit=1)
    assert not await granted(charges, "b", limit=1)

    assert await granted(refunds, "a", limit=2)
    assert await granted(refunds, "b", limit=2)
    await release(charges, "a")
    assert not await granted(refunds, "c", limit=2)


def test_one_name_is_one_scope() -> None:
    provider = InMemorySynchronization()

    assert provider.scope("gpu") is provider.scope("gpu")
    assert provider.scope("gpu") is not provider.scope("cpu")
    assert provider.scope("gpu").name == "gpu"


def test_scopes_nobody_holds_are_forgotten() -> None:
    provider = InMemorySynchronization()

    for number in range(20_000):
        provider.scope(f"tenant:{number}")

    assert len(provider.snapshot().scopes) <= 1  # at most the last one, still referenced


async def test_a_scope_with_claims_is_kept_though_nobody_holds_it() -> None:
    provider = InMemorySynchronization()
    assert await granted(provider.scope("s"), "a")

    assert provider.snapshot().scopes == ("s",)
    assert not await granted(provider.scope("s"), "b")
    await release(provider.scope("s"), "a")
    assert provider.snapshot().scopes == ()


async def test_a_held_scope_and_a_new_request_for_its_name_are_one_limit() -> None:
    provider = InMemorySynchronization()
    held = provider.scope("s")
    assert await granted(held, "a")
    await release(held, "a")  # idle now, but still held

    assert provider.scope("s") is held
    assert await granted(held, "b")
    assert not await granted(provider.scope("s"), "c")


async def test_a_scope_somebody_waits_on_is_kept() -> None:
    provider = InMemorySynchronization()
    waiter = asyncio.create_task(provider.scope("s").wait_changed())
    await settle()
    assert provider.snapshot().scopes == ("s",)

    assert await granted(provider.scope("s"), "a")
    await release(provider.scope("s"), "a")
    await settle()

    assert waiter.done()


async def test_a_claim_weighs_its_cost() -> None:
    scope = a_scope()

    assert await granted(scope, "a", limit=5, cost=3)
    assert not await granted(scope, "b", limit=5, cost=3)
    assert await granted(scope, "c", limit=5, cost=2)

    await release(scope, "a")
    assert await granted(scope, "b", limit=5, cost=3)


async def test_a_grouped_claim_checks_the_group_limit_and_the_global_limit_together() -> None:
    scope = a_scope()
    limits: dict[str, Any] = {"limit": 2, "global_limit": 3}

    assert await granted(scope, "a1", group="a", **limits)
    assert await granted(scope, "a2", group="a", **limits)
    assert not await granted(scope, "a3", group="a", **limits)  # group full, global is not
    assert await granted(scope, "b1", group="b", **limits)
    assert not await granted(scope, "b2", group="b", **limits)  # global full, group is not

    await release(scope, "a1")
    assert await granted(scope, "b2", group="b", **limits)


async def test_a_refused_grouped_claim_takes_nothing_from_either_limit() -> None:
    scope = a_scope()
    assert await granted(scope, "a1", group="a", limit=1, global_limit=2)

    assert not await granted(scope, "a2", group="a", limit=1, global_limit=2)

    assert await granted(scope, "b1", group="b", limit=1, global_limit=2)


async def test_an_emptied_group_starts_again_from_nothing() -> None:
    scope = a_scope()
    assert await granted(scope, "a1", group="a")

    await release(scope, "a1")

    assert await granted(scope, "a2", group="a")
    assert not await granted(scope, "a3", group="a")


async def test_the_global_limit_counts_claims_without_a_group() -> None:
    scope = a_scope()
    assert await granted(scope, "plain", limit=5)

    assert not await granted(scope, "a1", group="a", limit=5, global_limit=1)
    assert await granted(scope, "a2", group="a", limit=5, global_limit=2)


async def test_a_group_limit_counts_cost_not_claims() -> None:
    scope = a_scope()
    assert await granted(scope, "a1", group="a", limit=5, cost=3)

    assert not await granted(scope, "a2", group="a", limit=5, cost=3)  # one over
    assert await granted(scope, "a3", group="a", limit=5, cost=2)


async def test_controllers_that_disagree_on_the_limit_are_each_held_to_their_own() -> None:
    scope = a_scope()
    assert await granted(scope, "low-1", limit=2)
    assert await granted(scope, "high-1", limit=4)
    assert await granted(scope, "high-2", limit=4)  # three held: above the lower limit

    assert not await granted(scope, "low-2", limit=2)
    await release(scope, "high-1")
    assert not await granted(scope, "low-2", limit=2)  # two held
    await release(scope, "high-2")
    assert await granted(scope, "low-2", limit=2)


async def test_replaying_an_identity_does_not_re_read_its_cost() -> None:
    scope = a_scope()
    assert await granted(scope, "a", limit=5, cost=1)

    assert await granted(scope, "a", limit=5, cost=5)

    assert await granted(scope, "b", limit=5, cost=4)  # "a" still counts one


async def test_a_claim_for_another_scope_is_refused() -> None:
    scope = a_scope("charge")
    misdirected = SynchronizationClaim(identity=identity("a", scope="refund"), limit=1)

    with pytest.raises(ValueError, match="names scope 'refund', not 'charge'"):
        await scope.claim(misdirected)

    assert await granted(scope, "b")


async def test_an_ungrouped_claim_counts_every_claim_of_the_scope() -> None:
    scope = a_scope()
    assert await granted(scope, "a1", group="a", limit=5)

    assert not await granted(scope, "plain", limit=1)


async def test_a_release_wakes_every_waiter() -> None:
    scope = a_scope()
    assert await granted(scope, "a")
    waiters = [asyncio.create_task(scope.wait_changed()) for _ in range(3)]
    await settle()
    assert not any(waiter.done() for waiter in waiters)

    await release(scope, "a")
    await settle()

    assert all(waiter.done() for waiter in waiters)


async def test_a_release_between_taking_the_waiter_and_awaiting_it_is_not_lost() -> None:
    scope = a_scope()
    assert await granted(scope, "a")
    changed = scope.wait_changed()

    await release(scope, "a")
    waiter = asyncio.ensure_future(changed)
    await settle()

    assert waiter.done()


async def test_a_release_of_nothing_or_in_another_scope_wakes_nobody() -> None:
    provider = InMemorySynchronization()
    scope, other = provider.scope("s"), provider.scope("other")
    assert await granted(other, "a")
    waiter = asyncio.create_task(scope.wait_changed())
    await settle()

    await release(scope, "never-claimed")
    await release(other, "a")
    await settle()

    assert not waiter.done()
    waiter.cancel()
    await asyncio.wait((waiter,))


async def test_cancelling_one_waiter_leaves_the_others_waiting() -> None:
    scope = a_scope()
    assert await granted(scope, "a")
    cancelled = asyncio.create_task(scope.wait_changed())
    kept = asyncio.create_task(scope.wait_changed())
    await settle()

    cancelled.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancelled
    await settle()
    assert not kept.done()

    await release(scope, "a")
    await settle()
    assert kept.done()


async def test_claim_and_release_commit_without_suspending() -> None:
    # With no await inside, cancellation cannot land between the check and the commit.
    scope = a_scope()
    request = SynchronizationClaim(identity=identity("a"), limit=1)

    with pytest.raises(StopIteration) as claimed:
        scope.claim(request).send(None)
    assert claimed.value.value == GrantedClaim(identity=identity("a"))

    with pytest.raises(StopIteration):
        scope.release(claimed.value.value).send(None)
    assert await granted(scope, "b")


async def test_a_claim_cancelled_before_it_ran_holds_nothing() -> None:
    scope = a_scope()
    pending = asyncio.create_task(claim(scope, "a"))

    pending.cancel()
    await asyncio.wait((pending,))

    assert await granted(scope, "b")


async def test_a_cancelled_job_still_releases_its_claim() -> None:
    scope = a_scope()
    forever = asyncio.Event()

    async def job() -> None:
        assert await granted(scope, "a")
        try:
            await forever.wait()
        finally:
            await release(scope, "a")

    running = asyncio.create_task(job())
    await settle()
    running.cancel()

    with pytest.raises(asyncio.CancelledError):
        await running
    assert await granted(scope, "b")


async def test_the_status_is_local_healthy_and_one_instance() -> None:
    assert a_scope().status() == ScopeStatus("local", "healthy", 1)


def test_the_snapshot_lists_the_scopes_in_use_by_name() -> None:
    provider = InMemorySynchronization()
    assert provider.snapshot() == ProviderSnapshot("local", "healthy", 1, ())

    held = [provider.scope(name) for name in ("b", "a", "b")]

    assert provider.snapshot() == ProviderSnapshot("local", "healthy", 1, ("a", "b"))
    assert held[0] is held[2]


@pytest.mark.parametrize("needed", [RATE_CAPABILITIES, GROUPED_CAPABILITIES])
def test_it_satisfies_concurrency_and_grouped_limits(needed: frozenset[Any]) -> None:
    require_capabilities(a_scope(), needed, utility="a controller")


def test_it_refuses_a_rate_because_a_claim_carries_no_period() -> None:
    with pytest.raises(ValueError) as rejected:
        require_capabilities(
            a_scope("partner-api"), THROUGHPUT_CAPABILITIES, utility="ThroughputController"
        )

    assert str(rejected.value) == (
        "ThroughputController requires 'atomic-throughput-reservation', "
        "'authoritative-time', 'configuration-epoch' from scope 'partner-api'"
    )


async def test_a_rate_claim_is_an_error_not_a_grant_or_an_endless_denial() -> None:
    scope = a_scope("partner-api")
    rate = SynchronizationClaim(
        identity=identity("a", scope="partner-api"),
        limit=1,
        rate=ThroughputRule(period=1.0, strategy=SlidingWindow()),
    )

    with pytest.raises(ValueError) as refused:
        await scope.claim(rate)

    assert str(refused.value) == (
        "scope 'partner-api' cannot grant a rate claim: InMemorySynchronization does not yet "
        "declare 'atomic-throughput-reservation'"
    )
    assert await granted(scope, "b")  # the refused claim counted nothing


@pytest.mark.parametrize(("name", "error"), [("", ValueError), (7, TypeError), (None, TypeError)])
def test_a_scope_name_must_be_a_non_empty_string(name: object, error: type[Exception]) -> None:
    with pytest.raises(error, match="scope name"):
        InMemorySynchronization().scope(name)  # type: ignore[arg-type]  # the mistake under test


def test_it_is_a_provider_by_shape() -> None:
    provider: SynchronizationProvider = InMemorySynchronization()

    assert provider.scope("s").name == "s"
