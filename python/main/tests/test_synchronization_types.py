"""The value types that cross the synchronization boundary."""

import dataclasses
import math
from typing import Any, get_args, get_type_hints

import pytest

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    FixedWindow,
    GrantedClaim,
    ProviderSnapshot,
    ScopeStatus,
    SlidingWindow,
    SynchronizationClaim,
    TokenBucket,
)


def identity(**changes: Any) -> ClaimIdentity:
    fields: dict[str, Any] = {
        "scope": "vendor",
        "instance_incarnation": "i-1",
        "controller": "rate-controller-1",
        "job_id": "j-1",
        "reservation": 0,
    }
    return ClaimIdentity(**(fields | changes))


def test_equal_identities_have_one_claim_id() -> None:
    assert identity().claim_id == identity().claim_id


@pytest.mark.parametrize(
    "changes",
    [
        {"scope": "other"},
        {"instance_incarnation": "i-2"},
        {"controller": "rate-controller-2"},
        {"job_id": "j-2"},
        {"reservation": 1},
    ],
)
def test_identities_that_differ_in_any_field_have_different_claim_ids(
    changes: dict[str, Any],
) -> None:
    assert identity(**changes).claim_id != identity().claim_id


@pytest.mark.parametrize(
    ("first", "second"),
    [
        (
            {"scope": "a:b", "instance_incarnation": "c"},
            {"scope": "a", "instance_incarnation": "b:c"},
        ),
        ({"controller": "a:b", "job_id": "c"}, {"controller": "a", "job_id": "b:c"}),
        ({"job_id": "%3A"}, {"job_id": ":"}),
    ],
)
def test_a_separator_inside_a_name_cannot_merge_two_claim_ids(
    first: dict[str, Any], second: dict[str, Any]
) -> None:
    assert identity(**first).claim_id != identity(**second).claim_id


def test_a_claim_defaults_to_one_ungrouped_unit_without_a_global_limit() -> None:
    claim = SynchronizationClaim(identity=identity(), limit=5)

    assert (claim.cost, claim.group, claim.global_limit) == (1, None, None)


def test_a_claim_is_a_concurrency_claim_of_the_first_epoch_by_default() -> None:
    claim = SynchronizationClaim(identity=identity(), limit=5)

    assert (claim.period, claim.strategy, claim.epoch) == (None, None, 1)


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=10)])
def test_a_rate_claim_says_its_period_and_strategy(
    strategy: FixedWindow | SlidingWindow | TokenBucket,
) -> None:
    claim = SynchronizationClaim(
        identity=identity(), limit=100, period=60, strategy=strategy, epoch=3
    )

    assert (claim.period, claim.strategy, claim.epoch) == (60.0, strategy, 3)
    assert isinstance(claim.period, float)


@pytest.mark.parametrize("period", [0, -1.0, math.inf, math.nan])
def test_a_period_must_be_positive_and_finite(period: float) -> None:
    with pytest.raises(ValueError, match="period"):
        SynchronizationClaim(identity=identity(), limit=1, period=period, strategy=SlidingWindow())


@pytest.mark.parametrize("period", [True, "1"])
def test_a_period_must_be_a_number(period: Any) -> None:
    with pytest.raises(TypeError, match="period"):
        SynchronizationClaim(identity=identity(), limit=1, period=period, strategy=SlidingWindow())


def test_a_period_needs_a_strategy() -> None:
    with pytest.raises(ValueError, match="period and strategy go together.*strategy is missing"):
        SynchronizationClaim(identity=identity(), limit=1, period=1.0)


def test_a_strategy_needs_a_period() -> None:
    with pytest.raises(ValueError, match="period and strategy go together.*period is missing"):
        SynchronizationClaim(identity=identity(), limit=1, strategy=SlidingWindow())


@pytest.mark.parametrize(("epoch", "error"), [(0, ValueError), (-1, ValueError), (1.5, TypeError)])
def test_an_epoch_is_a_whole_number_from_one(epoch: Any, error: type[Exception]) -> None:
    with pytest.raises(error, match="epoch"):
        SynchronizationClaim(identity=identity(), limit=1, epoch=epoch)


@pytest.mark.parametrize(
    "value",
    [
        identity(),
        SynchronizationClaim(identity=identity(), limit=1),
        GrantedClaim(identity=identity()),
        DeniedClaim(retry="when-signalled"),
        ScopeStatus("local", "healthy", 1),
        ProviderSnapshot("local", "healthy", 1, ("vendor",)),
    ],
)
def test_the_values_are_frozen(value: object) -> None:
    name = dataclasses.fields(value)[0].name  # type: ignore[arg-type]  # every case is a dataclass

    with pytest.raises(dataclasses.FrozenInstanceError):
        setattr(value, name, None)


def test_claim_values_take_keywords_only() -> None:
    with pytest.raises(TypeError):
        GrantedClaim(identity())  # type: ignore[call-arg]  # the point of the test


def test_a_denial_says_when_to_ask_again() -> None:
    assert DeniedClaim(retry="when-signalled").retry_in is None
    assert DeniedClaim(retry="at", retry_in=2.5).retry_in == 2.5


def test_a_decision_is_a_grant_or_a_denial() -> None:
    assert set(get_args(ClaimDecision)) == {GrantedClaim, DeniedClaim}


def test_the_capabilities_are_the_nine_of_the_page() -> None:
    assert get_args(Capability) == (
        "membership",
        "atomic-concurrency-claim",
        "atomic-grouped-claim",
        "atomic-throughput-reservation",
        "leases",
        "idempotent-identities",
        "authoritative-time",
        "configuration-epoch",
        "health-and-degradation",
    )


def test_a_provider_snapshot_is_a_scope_status_with_scope_names() -> None:
    snapshot = ProviderSnapshot("accurate", "degraded", 3, ("a", "b"))

    assert isinstance(snapshot, ScopeStatus)
    assert (snapshot.mode, snapshot.state, snapshot.live_instances) == ("accurate", "degraded", 3)
    assert snapshot.scopes == ("a", "b")


# SP-016: only names, numbers and strategy options cross the boundary; nothing can carry a
# function or its arguments.
def test_a_claim_can_carry_only_names_and_numbers() -> None:
    assert get_type_hints(ClaimIdentity) == {
        "scope": str,
        "instance_incarnation": str,
        "controller": str,
        "job_id": str,
        "reservation": int,
    }
    assert get_type_hints(SynchronizationClaim) == {
        "identity": ClaimIdentity,
        "limit": int,
        "cost": int,
        "group": str | None,
        "global_limit": int | None,
        "period": float | None,
        "strategy": FixedWindow | SlidingWindow | TokenBucket | None,
        "epoch": int,
    }
