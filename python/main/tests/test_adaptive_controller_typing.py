"""What the type checkers see of `adaptive=` and `classify=`. pytest only runs it.

Each ignored line is a call that must not type-check: both checkers fail on an
unused ignore (pyright by the comment below).
"""

# pyright: reportUnnecessaryTypeIgnoreComment=true

from collections.abc import Callable, Sequence
from typing import Any, assert_type

from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    CapacityProposal,
    DefaultOverclockPolicy,
    Keep,
    OutcomeClass,
    RateController,
    adaptive_policy,
)


def _count(state: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
    return state + 1, Keep("steady")


def _means(error: Exception) -> OutcomeClass:
    return "ignore"


def _words(error: Exception) -> str:
    return "ignore"


async def _later(error: Exception) -> OutcomeClass:
    return "ignore"


class _Written:
    """A policy written out as a class, with no base."""

    nominal: int | None = None
    evaluate_every: float = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        return ()

    def initial_state(self) -> int:
        return 0

    def __call__(self, state: int, sample: AdaptiveSample, /) -> tuple[int, CapacityProposal]:
        return state, Keep("steady")


class _NoNominal:
    evaluate_every: float = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        return ()

    def initial_state(self) -> int:
        return 0

    def __call__(self, state: int, sample: AdaptiveSample, /) -> tuple[int, CapacityProposal]:
        return state, Keep("steady")


async def test_every_documented_policy_and_classifier_is_accepted() -> None:
    preset = DefaultOverclockPolicy(
        nominal=1, enter_after=1, exit_after=1, max_duration=1, cooldown=1
    )
    async with RateController(2, adaptive=adaptive_policy(_count, initial=0), classify=_means) as a:
        assert_type(a.options.adaptive, AdaptiveCapacityPolicy[Any] | None)
        assert_type(a.options.classify, Callable[[Exception], OutcomeClass] | None)
    async with RateController(2, adaptive=preset, classify=lambda error: "throttled"):
        pass
    async with RateController(2, adaptive=_Written(), classify=None):
        pass


def _never_called() -> None:
    """Calls that a type checker must reject."""
    RateController(2, adaptive=_count)  # type: ignore[arg-type]  # wrap it with adaptive_policy
    RateController(2, adaptive=_NoNominal())  # type: ignore[arg-type]  # a member is missing
    RateController(2, adaptive="overclock")  # type: ignore[arg-type]  # not a policy
    RateController(2, classify=_words)  # type: ignore[arg-type]  # any string is not a class
    RateController(2, classify=_later)  # type: ignore[arg-type]  # async
    RateController(2, adaptive_policy=None)  # type: ignore[call-arg]  # unknown keyword
