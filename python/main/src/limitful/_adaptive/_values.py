"""The values a policy reads and returns, the policy protocol, and `adaptive_policy`."""

import inspect
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Generic, Protocol, TypeVar

from .._errors import describe
from .._events import OutcomeClass
from .._options import require_int
from .._time import duration_seconds

S = TypeVar("S")


@dataclass(frozen=True, slots=True)
class AdaptiveSample:
    """What a policy is told at one evaluation: limits, load, and outcomes since the last one."""

    nominal: int
    effective: int
    minimum: int
    maximum: int
    utilization: float
    queued: int
    outcomes: Mapping[OutcomeClass, int]
    at: float


@dataclass(frozen=True, slots=True)
class Keep:
    """Proposes to leave the effective limit as it is."""

    reason: str


@dataclass(frozen=True, slots=True)
class Nominal:
    """Proposes to return to the nominal value."""

    reason: str


@dataclass(frozen=True, slots=True)
class SetCapacity:
    """Proposes an effective limit, which the controller clamps to the sample's bounds."""

    capacity: int
    reason: str


CapacityProposal = Keep | Nominal | SetCapacity


class AdaptiveCapacityPolicy(Protocol[S]):
    """A pure `(state, sample) -> (state, proposal)` callable that moves a limit."""

    @property
    def nominal(self) -> int | None:
        """The starting effective limit; `None` means the ceiling."""
        ...

    @property
    def evaluate_every(self) -> float | timedelta:
        """How often the controller samples and asks."""
        ...

    def check(self, ceiling: int) -> Sequence[str]:
        """Warnings for a setup that runs but makes no sense under `ceiling`."""
        ...

    def initial_state(self) -> S:
        """The state passed to the first evaluation."""
        ...

    def __call__(self, state: S, sample: AdaptiveSample, /) -> tuple[S, CapacityProposal]:
        """Answer one sample with the next state and a proposal."""
        ...


def is_async(function: object) -> bool:
    """Whether calling `function` would only make a coroutine."""
    # The type's `__call__` covers an object whose `__call__` is async.
    return inspect.iscoroutinefunction(function) or inspect.iscoroutinefunction(
        type(function).__call__
    )


def discard_coroutine(value: object) -> bool:
    """Close a coroutine that user code handed back, so nothing is left unawaited."""
    if not inspect.iscoroutine(value):
        return False
    value.close()
    return True


def nominal_warnings(nominal: int | None, ceiling: int) -> tuple[str, ...]:
    """The warning every shipped policy gives when nominal leaves no room to overclock."""
    if nominal is None or nominal < ceiling:
        return ()
    if nominal == ceiling:
        return (
            f"nominal={describe(nominal)} equals the ceiling {describe(ceiling)}: there is no room to overclock",
        )
    return (
        f"nominal={describe(nominal)} is above the ceiling {describe(ceiling)}: the ceiling holds, "
        "and there is no room to overclock",
    )


@dataclass(frozen=True, slots=True)
class _FunctionPolicy(Generic[S]):
    """A policy made of a pure function and its first state."""

    fn: Callable[[S, AdaptiveSample], tuple[S, CapacityProposal]]
    initial: S
    nominal: int | None
    evaluate_every: float | timedelta

    def check(self, ceiling: int) -> Sequence[str]:
        return nominal_warnings(self.nominal, ceiling)

    def initial_state(self) -> S:
        return self.initial

    def __call__(self, state: S, sample: AdaptiveSample, /) -> tuple[S, CapacityProposal]:
        return self.fn(state, sample)


def adaptive_policy(
    fn: Callable[[S, AdaptiveSample], tuple[S, CapacityProposal]],
    *,
    initial: S,
    nominal: int | None = None,
    evaluate_every: float | timedelta = 1.0,
) -> AdaptiveCapacityPolicy[S]:
    """Build a policy from a pure function; `nominal=None` starts at the ceiling."""
    if not callable(fn):
        raise TypeError(f"fn must be a (state, sample) function, got {type(fn).__name__}")
    if is_async(fn):
        raise TypeError("fn must be a plain function, not an async one")
    if nominal is not None:
        require_int(nominal, "nominal", minimum=1)
    duration_seconds(evaluate_every, "evaluate_every")
    return _FunctionPolicy(fn, initial, nominal, evaluate_every)
