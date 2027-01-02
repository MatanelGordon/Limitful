"""The back-off recipe of the adaptive capacity page, run against the engine.

The two definitions below are the page's, and one test keeps them identical.
"""

import inspect
from dataclasses import dataclass
from pathlib import Path

import pytest

from limitful import AdaptiveSample, CapacityProposal, Nominal, SetCapacity, adaptive_policy
from limitful._adaptive import AdaptiveEngine

PAGE = Path(__file__).parents[3] / "docs" / "python" / "v1" / "adaptive-capacity-policy.md"


@dataclass(frozen=True)
class Backoff:
    target: int | None = None  # the reduced limit held; None: the configured one
    calm: int = 0


def back_off(state: Backoff, sample: AdaptiveSample) -> tuple[Backoff, CapacityProposal]:
    pressure = sample.outcomes.get("throttled", 0) + sample.outcomes.get("overloaded", 0)
    if pressure:
        target = max(sample.minimum, sample.effective // 2)
        return Backoff(target), SetCapacity(target, "downstream-throttled")
    if state.target is None:
        return state, Nominal("steady")
    if state.target >= sample.nominal:
        # A ceiling holds the limit down: calm here says nothing about more.
        return Backoff(state.target), SetCapacity(state.target, "held-by-ceiling")
    if state.calm < 9:
        return Backoff(state.target, state.calm + 1), SetCapacity(state.target, "waiting-for-calm")
    if state.target + 1 >= sample.nominal:
        return Backoff(), Nominal("recovered")
    return Backoff(state.target + 1), SetCapacity(state.target + 1, "recovering")


class Search:
    def __init__(self, ceiling: int) -> None:
        self.engine = AdaptiveEngine(
            adaptive_policy(back_off, initial=Backoff(), evaluate_every=1.0), ceiling=ceiling
        )
        self.now = 0

    def sample(self, count: int = 1, *, throttled: bool = False) -> int:
        for _ in range(count):
            self.now += 1
            if throttled:
                self.engine.record("throttled")
            self.engine.evaluate(now=float(self.now), utilization=1.0, queued=1)
        return self.engine.effective


def throttled_to_two() -> Search:
    search = Search(32)
    assert [search.sample(throttled=True) for _ in range(4)] == [16, 8, 4, 2]
    return search


@pytest.mark.parametrize("definition", [Backoff, back_off])
def test_the_page_shows_the_tested_recipe(definition: object) -> None:
    assert inspect.getsource(definition) in PAGE.read_text(encoding="utf-8")  # type: ignore[arg-type]  # a class or a function


def test_a_ceiling_that_meets_the_reduced_limit_is_not_recovery() -> None:
    search = throttled_to_two()

    search.engine.set_ceiling(2)
    search.sample()

    assert search.engine.set_ceiling(32).current == 2


def test_calm_under_a_ceiling_at_the_reduced_limit_proves_nothing() -> None:
    search = throttled_to_two()
    search.engine.set_ceiling(2)
    search.sample(100)

    assert search.engine.set_ceiling(32).current == 2
    assert search.sample(9) == 2
    assert search.sample() == 3


def test_it_recovers_by_one_per_ten_calm_samples_up_to_the_configured_limit() -> None:
    search = throttled_to_two()

    assert search.sample(9) == 2
    assert search.sample() == 3
    assert search.sample(10) == 4
    assert search.sample(10 * 28) == 32
    # Recovered, so a raised limit is followed again.
    assert search.engine.set_ceiling(64).current == 64


def test_pressure_halves_again_and_restarts_the_count() -> None:
    search = throttled_to_two()
    search.sample(5)

    assert search.sample(throttled=True) == 1
    assert search.sample(9) == 1
    assert search.sample() == 2
