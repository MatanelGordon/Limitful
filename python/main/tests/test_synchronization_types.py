"""The value types that cross the synchronization boundary."""

import dataclasses
import math
from datetime import timedelta
from typing import Any, get_args, get_type_hints

import pytest

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    FixedWindow,
    GrantedClaim,
    ManualQuota,
    ProviderSnapshot,
    RefillQuota,
    ResetQuota,
    ScopeStatus,
    SlidingWindow,
    SynchronizationClaim,
    ThroughputRule,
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


def a_rule(**changes: Any) -> ThroughputRule:
    fields: dict[str, Any] = {"period": 60, "strategy": SlidingWindow()}
    return ThroughputRule(**(fields | changes))


def a_claim(**changes: Any) -> SynchronizationClaim:
    fields: dict[str, Any] = {"identity": identity(), "limit": 10}
    return SynchronizationClaim(**(fields | changes))


def test_a_claim_without_a_rate_is_a_concurrency_claim() -> None:
    assert a_claim().rate is None


def test_a_rule_defaults_to_no_spacing_no_smoothing_no_quota_and_the_first_epoch() -> None:
    rule = a_rule()

    assert (rule.minimum_start_spacing, rule.smooth, rule.quota, rule.epoch) == (
        None,
        False,
        None,
        1,
    )
    assert rule.period == 60.0
    assert isinstance(rule.period, float)


def test_a_rule_carries_every_pacing_option_of_the_controller() -> None:
    quota = ManualQuota(capacity=5, initial_credits=5)
    rule = a_rule(minimum_start_spacing=timedelta(milliseconds=100), smooth=True, quota=quota)

    assert (rule.minimum_start_spacing, rule.smooth, rule.quota) == (0.1, True, quota)
    assert a_rule(minimum_start_spacing=0).minimum_start_spacing == 0.0
    assert a_claim(rate=rule).rate is rule


@pytest.mark.parametrize("period", [0, -1.0, math.inf, math.nan])
def test_a_period_must_be_positive_and_finite(period: float) -> None:
    with pytest.raises(ValueError, match="period"):
        a_rule(period=period)


@pytest.mark.parametrize("period", [None, True, "1"])
def test_a_period_must_be_a_number(period: Any) -> None:
    with pytest.raises(TypeError, match="period"):
        a_rule(period=period)


@pytest.mark.parametrize("spacing", [-1.0, math.inf, math.nan])
def test_a_spacing_cannot_be_negative_or_endless(spacing: float) -> None:
    with pytest.raises(ValueError, match="minimum_start_spacing"):
        a_rule(minimum_start_spacing=spacing)


@pytest.mark.parametrize(("epoch", "error"), [(0, ValueError), (-1, ValueError), (1.5, TypeError)])
def test_an_epoch_is_a_whole_number_from_one(epoch: Any, error: type[Exception]) -> None:
    with pytest.raises(error, match="epoch"):
        a_rule(epoch=epoch)


@pytest.mark.parametrize("name", ["limit", "cost", "global_limit"])
@pytest.mark.parametrize(("value", "error"), [(0, ValueError), (1.5, TypeError), (True, TypeError)])
def test_the_counts_of_a_claim_are_whole_numbers_from_one(
    name: str, value: Any, error: type[Exception]
) -> None:
    with pytest.raises(error, match=name):
        a_claim(**{name: value})


@pytest.mark.parametrize(
    "fields", [{"limit": 2, "cost": 3}, {"limit": 5, "cost": 3, "global_limit": 2}]
)
def test_a_cost_that_can_never_fit_is_refused(fields: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="can never fit"):
        a_claim(**fields)


def test_a_token_bucket_may_grant_a_cost_above_the_limit_up_to_its_capacity() -> None:
    rule = a_rule(strategy=TokenBucket(capacity=100))

    assert a_claim(limit=10, cost=100, rate=rule).cost == 100
    with pytest.raises(ValueError, match="can never fit"):
        a_claim(limit=10, cost=101, rate=rule)


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow()])
def test_a_window_cannot_grant_a_cost_above_the_limit(
    strategy: FixedWindow | SlidingWindow,
) -> None:
    with pytest.raises(ValueError, match="can never fit"):
        a_claim(limit=10, cost=11, rate=a_rule(strategy=strategy))


def test_a_cost_above_the_quota_capacity_can_never_fit() -> None:
    rule = a_rule(quota=ManualQuota(capacity=5, initial_credits=0))

    with pytest.raises(ValueError, match="can never fit"):
        a_claim(limit=10, cost=6, rate=rule)


@pytest.mark.parametrize("fields", [{"group": "a"}, {"global_limit": 10}])
def test_a_rate_claim_has_no_group_and_no_global_limit(fields: dict[str, Any]) -> None:
    with pytest.raises(ValueError, match="group and global_limit"):
        a_claim(rate=a_rule(), **fields)


@pytest.mark.parametrize(
    ("fields", "error"),
    [
        ({"retry": "at"}, TypeError),
        ({"retry": "at", "retry_in": -1.0}, ValueError),
        ({"retry": "at", "retry_in": math.inf}, ValueError),
        ({"retry": "at", "retry_in": math.nan}, ValueError),
        ({"retry": "when-signalled", "retry_in": 1.0}, ValueError),
        ({"retry": "later"}, ValueError),
    ],
)
def test_a_denial_that_makes_no_sense_is_refused(
    fields: dict[str, Any], error: type[Exception]
) -> None:
    with pytest.raises(error, match="retry"):
        DeniedClaim(**fields)


def test_a_denial_may_say_to_ask_again_at_once() -> None:
    assert DeniedClaim(retry="at", retry_in=0).retry_in == 0.0


@pytest.mark.parametrize(
    "value",
    [
        identity(),
        SynchronizationClaim(identity=identity(), limit=1),
        GrantedClaim(identity=identity()),
        DeniedClaim(retry="when-signalled"),
        ThroughputRule(period=1.0, strategy=SlidingWindow()),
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
        "rate": ThroughputRule | None,
    }
    assert get_type_hints(ThroughputRule) == {
        "period": float,
        "strategy": FixedWindow | SlidingWindow | TokenBucket,
        "minimum_start_spacing": float | None,
        "smooth": bool,
        "quota": ManualQuota | RefillQuota | ResetQuota | None,
        "epoch": int,
    }
