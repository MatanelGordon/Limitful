"""The public values of the adaptive policy and `adaptive_policy`."""

from collections.abc import Callable
from dataclasses import FrozenInstanceError, replace
from datetime import timedelta
from types import MappingProxyType
from typing import Any

import pytest

import limitful
from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    CapacityProposal,
    Keep,
    Nominal,
    SetCapacity,
    adaptive_policy,
)

SAMPLE = AdaptiveSample(8, 8, 1, 8, 0.5, 0, MappingProxyType({}), 10.0)


def keep(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    return None, Keep("steady")


def test_the_public_names_are_exported() -> None:
    names = {
        "AdaptiveCapacityPolicy",
        "AdaptiveSample",
        "CapacityProposal",
        "DefaultOverclockPolicy",
        "Keep",
        "Nominal",
        "SetCapacity",
        "adaptive_policy",
    }

    assert names <= set(limitful.__all__)


def test_a_sample_and_the_proposals_cannot_be_changed() -> None:
    for value, field in (
        (SAMPLE, "effective"),
        (Keep("a"), "reason"),
        (Nominal("b"), "reason"),
        (SetCapacity(2, "c"), "capacity"),
    ):
        with pytest.raises(FrozenInstanceError):
            setattr(value, field, 1)


def test_a_sample_keeps_the_documented_field_order() -> None:
    sample = AdaptiveSample(5, 6, 1, 9, 0.25, 3, MappingProxyType({"throttled": 2}), 4.0)

    assert (sample.nominal, sample.effective, sample.minimum, sample.maximum) == (5, 6, 1, 9)
    assert (sample.utilization, sample.queued, sample.at) == (0.25, 3, 4.0)
    assert sample.outcomes == {"throttled": 2}


def test_a_function_becomes_a_policy_with_the_documented_defaults() -> None:
    policy = adaptive_policy(keep, initial=None)

    assert policy.nominal is None
    assert policy.evaluate_every == 1.0
    assert policy.initial_state() is None
    assert policy(None, SAMPLE) == (None, Keep("steady"))


def test_a_function_policy_carries_its_options_and_initial_state() -> None:
    def count(state: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
        return state + 1, Nominal("counted")

    policy: AdaptiveCapacityPolicy[int] = adaptive_policy(
        count, initial=7, nominal=4, evaluate_every=timedelta(seconds=2)
    )

    assert (policy.nominal, policy.initial_state()) == (4, 7)
    assert policy.evaluate_every == timedelta(seconds=2)
    assert policy(policy.initial_state(), SAMPLE) == (8, Nominal("counted"))


@pytest.mark.parametrize(
    ("build", "error", "message"),
    [
        (lambda: adaptive_policy(keep, initial=None, nominal=0), ValueError, "nominal"),
        (lambda: adaptive_policy(keep, initial=None, nominal=True), TypeError, "nominal"),
        (lambda: adaptive_policy(keep, initial=None, evaluate_every=0), ValueError, "evaluate"),
        (lambda: adaptive_policy(keep, initial=None, evaluate_every=-1), ValueError, "evaluate"),
        (lambda: adaptive_policy(None, initial=None), TypeError, "fn"),  # type: ignore[arg-type]  # the bad value under test
    ],
)
def test_bad_configuration_is_rejected_at_construction(
    build: Callable[[], Any], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        build()


def test_a_function_policy_warns_when_nominal_leaves_no_room_to_overclock() -> None:
    assert adaptive_policy(keep, initial=None).check(8) == ()
    assert adaptive_policy(keep, initial=None, nominal=7).check(8) == ()

    [at_ceiling] = adaptive_policy(keep, initial=None, nominal=8).check(8)
    [above] = adaptive_policy(keep, initial=None, nominal=12).check(8)

    assert "nominal=8" in at_ceiling and "no room" in at_ceiling
    assert "nominal=12" in above and "above the ceiling 8" in above


def test_a_function_policy_is_a_value() -> None:
    policy = adaptive_policy(keep, initial=None, nominal=3)

    assert policy == adaptive_policy(keep, initial=None, nominal=3)
    assert replace(SAMPLE) == SAMPLE


async def _async_keep(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    return None, Keep("steady")


def test_an_async_function_is_refused_at_construction() -> None:
    with pytest.raises(TypeError, match="fn must be a plain function, not an async one"):
        adaptive_policy(_async_keep, initial=None)  # type: ignore[arg-type]  # the bad value under test
