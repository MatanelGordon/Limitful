"""Helpers shared by the adaptive engine's tests."""

from typing import Any

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    CapacityProposal,
    DefaultOverclockPolicy,
    Keep,
    adaptive_policy,
)
from limitful._adaptive import AdaptiveEngine


def scripted(
    *proposals: Any, nominal: int | None = None, seen: list[AdaptiveSample] | None = None
) -> AdaptiveCapacityPolicy[int]:
    """A policy that answers with `proposals` in turn; an exception is raised."""

    def answer(index: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
        if seen is not None:
            seen.append(sample)
        proposal = proposals[index] if index < len(proposals) else Keep("script-over")
        if isinstance(proposal, BaseException):
            raise proposal
        return index + 1, proposal

    return adaptive_policy(answer, initial=0, nominal=nominal)


def tick(engine: AdaptiveEngine, now: float, *, utilization: float = 1.0, queued: int = 5) -> int:
    return engine.evaluate(now=now, utilization=utilization, queued=queued).current


def overclocked_engine() -> AdaptiveEngine:
    """Nominal 2 under a ceiling of 4, overclocked at t=4."""
    policy = DefaultOverclockPolicy(
        nominal=2, enter_after=3.0, exit_after=1.0, max_duration=10.0, cooldown=30.0
    )
    engine = AdaptiveEngine(policy, ceiling=4)
    assert [tick(engine, now) for now in (1.0, 2.0, 3.0, 4.0)] == [2, 2, 2, 4]
    return engine
