"""The value types that cross the synchronization boundary."""

import dataclasses
from typing import Any, get_args, get_type_hints

import pytest

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    ProviderSnapshot,
    ScopeStatus,
    SynchronizationClaim,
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


# SP-016: only names and numbers cross the boundary; nothing can carry a function or its arguments.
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
    }
