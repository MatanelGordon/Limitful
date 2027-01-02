"""Policies, failures and classifiers shared by the adaptive controller tests."""

from collections.abc import Callable

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    CapacityProposal,
    EffectiveLimitChanged,
    Keep,
    OutcomeClass,
    SetCapacity,
    adaptive_policy,
)
from limitful.testing import EventRecorder


class RefusedError(Exception):
    """A failure that states what the classifier should make of it."""

    def __init__(self, means: OutcomeClass) -> None:
        super().__init__(means)
        self.means: OutcomeClass = means


def classify(error: Exception) -> OutcomeClass:
    return error.means if isinstance(error, RefusedError) else "transient-failure"


async def refuse(means: OutcomeClass) -> str:
    raise RefusedError(means)


class Script:
    """A policy that answers with whatever the test queued, and records what it saw."""

    def __init__(self) -> None:
        self.samples: list[AdaptiveSample] = []
        self.answers: list[CapacityProposal | BaseException] = []

    def __call__(self, state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
        self.samples.append(sample)
        answer = self.answers.pop(0) if self.answers else Keep("steady")
        if isinstance(answer, BaseException):
            raise answer
        return None, answer

    def policy(
        self, *, nominal: int | None = None, every: float = 1.0
    ) -> AdaptiveCapacityPolicy[None]:
        return adaptive_policy(self, initial=None, nominal=nominal, evaluate_every=every)


def back_off(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    """Halve on throttled or overloaded, otherwise stay."""
    if sample.outcomes.get("throttled", 0) or sample.outcomes.get("overloaded", 0):
        return None, SetCapacity(sample.effective // 2, "downstream-pressure")
    return None, Keep("calm")


def backing_off(nominal: int | None = None) -> AdaptiveCapacityPolicy[None]:
    return adaptive_policy(back_off, initial=None, nominal=nominal)


def changes(events: EventRecorder) -> list[tuple[int, int, str]]:
    """Each accepted change as `(previous, current, reason)`."""
    return [(e.previous, e.current, e.reason) for e in events.of_type(EffectiveLimitChanged)]


def outcomes_of(script: Script) -> list[dict[OutcomeClass, int]]:
    return [dict(sample.outcomes) for sample in script.samples]


def failing_classifier(error: Exception) -> OutcomeClass:
    raise RuntimeError("classifier bug")


Classifier = Callable[[Exception], OutcomeClass]
