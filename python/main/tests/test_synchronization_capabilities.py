"""The capability check controllers run at construction (D-150).

These prove the helper. That a controller calls it before accepting work is
proven with the controllers.
"""

from typing import Any, Literal

import pytest

from limitful import (
    Capability,
    ClaimDecision,
    GrantedClaim,
    InvalidJobOptionsError,
    ScopeStatus,
    SynchronizationClaim,
)
from limitful._synchronization import (
    GROUPED_CAPABILITIES,
    LOOSE_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
    require_capabilities,
)

# What a backend that can only hold concurrency slots declares (the page's example).
CONCURRENCY_ONLY: frozenset[Capability] = frozenset(
    {
        "membership",
        "atomic-concurrency-claim",
        "idempotent-identities",
        "leases",
        "health-and-degradation",
    }
)


class DeclaringScope:
    def __init__(
        self,
        capabilities: frozenset[Capability],
        *,
        name: str = "partner-api",
        mode: Literal["local", "accurate", "loose"] = "accurate",
    ) -> None:
        self._capabilities = capabilities
        self._name = name
        self._mode: Literal["local", "accurate", "loose"] = mode

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return self._capabilities

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        raise AssertionError("the check must not claim")

    async def release(self, claim: GrantedClaim, /) -> None:
        raise AssertionError("the check must not release")

    async def wait_changed(self) -> None:
        raise AssertionError("the check must not wait")

    def status(self) -> ScopeStatus:
        return ScopeStatus(self._mode, "healthy", 1)


def test_the_requirements_are_the_rows_of_the_page() -> None:
    assert RATE_CAPABILITIES == CONCURRENCY_ONLY
    assert {
        "atomic-throughput-reservation",
        "authoritative-time",
        "idempotent-identities",
        "configuration-epoch",
        "membership",
        "health-and-degradation",
    } == THROUGHPUT_CAPABILITIES
    assert {
        "atomic-grouped-claim",
        "idempotent-identities",
        "leases",
        "membership",
        "health-and-degradation",
    } == GROUPED_CAPABILITIES
    assert {"membership", "health-and-degradation"} == LOOSE_CAPABILITIES


def test_a_sufficient_scope_is_accepted() -> None:
    require_capabilities(
        DeclaringScope(CONCURRENCY_ONLY), RATE_CAPABILITIES, utility="RateController"
    )


# SP-003 (helper only): the error names the utility and every missing capability.
# SP-013 (helper only): a throughput requirement includes authoritative time.
def test_a_missing_capability_is_a_value_error_naming_utility_capabilities_and_scope() -> None:
    with pytest.raises(ValueError) as rejected:
        require_capabilities(
            DeclaringScope(CONCURRENCY_ONLY),
            THROUGHPUT_CAPABILITIES,
            utility="ThroughputController",
        )

    assert str(rejected.value) == (
        "ThroughputController requires 'atomic-throughput-reservation', "
        "'authoritative-time', 'configuration-epoch' from scope 'partner-api'"
    )
    assert not isinstance(rejected.value, InvalidJobOptionsError)


# SP-014 (helper only): single-limit claims do not serve grouped limits.
def test_concurrency_claims_do_not_satisfy_a_grouped_requirement() -> None:
    with pytest.raises(ValueError, match="'atomic-grouped-claim'"):
        require_capabilities(
            DeclaringScope(CONCURRENCY_ONLY),
            GROUPED_CAPABILITIES,
            utility="GroupedRateController",
        )


# SP-004 (helper only): only the declaration counts, never a name.
def test_a_name_that_sounds_capable_declares_nothing() -> None:
    with pytest.raises(ValueError, match="'atomic-concurrency-claim'"):
        require_capabilities(
            DeclaringScope(frozenset(), name="redis-atomic"),
            RATE_CAPABILITIES,
            utility="RateController",
        )


def test_a_loose_scope_needs_only_membership_and_health() -> None:
    require_capabilities(
        DeclaringScope(LOOSE_CAPABILITIES, mode="loose"),
        THROUGHPUT_CAPABILITIES,
        utility="ThroughputController",
    )


# SP-020 (helper only): membership and health are required in every mode.
@pytest.mark.parametrize("mode", ["local", "accurate", "loose"])
@pytest.mark.parametrize("missing", ["membership", "health-and-degradation"])
def test_membership_and_health_are_required_in_every_mode(
    mode: Literal["local", "accurate", "loose"], missing: Capability
) -> None:
    scope = DeclaringScope(RATE_CAPABILITIES - {missing}, mode=mode)

    with pytest.raises(ValueError, match=f"'{missing}'"):
        require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")


def test_passing_something_that_is_not_a_scope_says_how_to_get_one() -> None:
    with pytest.raises(TypeError, match=r"provider\.scope\(name\)"):
        require_capabilities(
            object(),  # type: ignore[arg-type]  # the mistake under test
            RATE_CAPABILITIES,
            utility="RateController",
        )


@pytest.mark.parametrize(
    "declared", [["membership"], "membership health-and-degradation", None], ids=type
)
def test_capabilities_that_are_not_a_set_name_the_scope(declared: Any) -> None:
    with pytest.raises(TypeError, match="scope 'partner-api' must declare its capabilities"):
        require_capabilities(DeclaringScope(declared), RATE_CAPABILITIES, utility="RateController")


def test_a_plain_set_of_capabilities_is_accepted() -> None:
    declared: Any = set(RATE_CAPABILITIES)

    require_capabilities(DeclaringScope(declared), RATE_CAPABILITIES, utility="RateController")
