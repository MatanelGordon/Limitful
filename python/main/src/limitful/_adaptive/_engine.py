"""The clock-free evaluation engine: one per controller that has a policy."""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, cast, get_args

from .._errors import JobCancelledError, describe
from .._events import (
    AdaptivePolicyFailed,
    EffectiveLimitChanged,
    LimitfulEvent,
    OutcomeClass,
)
from .._options import require_int
from .._time import duration_seconds
from ._values import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    Keep,
    Nominal,
    SetCapacity,
    discard_coroutine,
    is_async,
)

# A limit of zero would stall the controller for good.
_MINIMUM = 1
_OUTCOMES: frozenset[str] = frozenset(get_args(OutcomeClass))
# These stop the program, so they are re-raised and never reported.
_STOPS = (KeyboardInterrupt, SystemExit, GeneratorExit)


@dataclass(frozen=True, slots=True)
class Adjustment:
    """What one engine call did: the limit to enforce now, and what to report."""

    nominal: int
    previous: int
    current: int
    reason: str
    error: Exception | None = None

    def events(self, source: str, occurred_at: float) -> tuple[LimitfulEvent, ...]:
        """The events to emit, in order, once `current` is enforced."""
        found: list[LimitfulEvent] = []
        if self.error is not None:
            found.append(AdaptivePolicyFailed(source, occurred_at, self.error, self.current))
        if self.current != self.previous:
            found.append(
                EffectiveLimitChanged(
                    source, occurred_at, self.nominal, self.previous, self.current, self.reason
                )
            )
        return tuple(found)


class AdaptiveEngine:
    """Holds the policy's state and the effective limit; no clock, timer or task."""

    def __init__(
        self,
        policy: AdaptiveCapacityPolicy[Any],
        *,
        ceiling: int,
        classify: Callable[[Exception], OutcomeClass] | None = None,
    ) -> None:
        _require_policy(policy)
        if classify is not None and not callable(classify):
            raise TypeError(f"classify must be a function or None, got {type(classify).__name__}")
        if is_async(classify):
            raise TypeError("classify must be a plain function, not an async one")
        nominal = policy.nominal
        if nominal is not None:
            require_int(nominal, "adaptive.nominal", minimum=_MINIMUM)
        self.interval = duration_seconds(policy.evaluate_every, "adaptive.evaluate_every")
        self._policy = policy
        self._classify = classify
        self._policy_nominal: int | None = nominal
        self._ceiling: int = require_int(ceiling, "ceiling", minimum=_MINIMUM)
        self._nominal: int = self._nominal_under(self._ceiling)
        self._effective: int = self._nominal
        self._state: Any = policy.initial_state()
        self._outcomes: dict[OutcomeClass, int] = {}
        self._closed = False
        # The limit the policy last asked for, before the ceiling; `None` means
        # nominal. Kept apart from the limit in force, which a ceiling can hold lower.
        self._asked: int | None = None

    @property
    def ceiling(self) -> int:
        """The number the controller was given."""
        return self._ceiling

    @property
    def nominal(self) -> int:
        """The policy's nominal value, within the ceiling."""
        return self._nominal

    @property
    def effective(self) -> int:
        """The limit the controller enforces now."""
        return self._effective

    def check(self) -> tuple[str, ...]:
        """The policy's warnings for the current ceiling."""
        return _require_messages(self._policy.check(self._ceiling))

    def record(self, outcome: OutcomeClass) -> None:
        """Count one classified outcome for the next sample; `"ignore"` is dropped."""
        if outcome not in _OUTCOMES:
            raise ValueError(f"unknown outcome {describe(outcome):.40}")
        if outcome != "ignore":
            self._outcomes[outcome] = self._outcomes.get(outcome, 0) + 1

    def record_failure(self, error: BaseException) -> Adjustment:
        """Classify and count a job's failure; a failing classifier falls back to nominal."""
        # A cancellation says nothing about the dependency.
        if not isinstance(error, Exception) or isinstance(error, JobCancelledError):
            return self._move(self._effective, "not-counted")
        if self._classify is None:
            self.record("transient-failure")
            return self._move(self._effective, "recorded")
        try:
            outcome = _require_outcome(self._classify(error))
        except BaseException as caught:
            self.record("transient-failure")
            return self._fail(caught, "classifier")
        self.record(outcome)
        return self._move(self._effective, "recorded")

    def evaluate(self, *, now: float, utilization: float, queued: int) -> Adjustment:
        """Ask the policy about the interval that just ended and apply its answer."""
        outcomes, self._outcomes = self._outcomes, {}
        sample = AdaptiveSample(
            self._nominal,
            self._effective,
            _MINIMUM,
            self._ceiling,
            min(1.0, max(0.0, utilization)),
            queued,
            MappingProxyType(outcomes),
            now,
        )
        try:
            state, proposal = _unpack(self._policy(self._state, sample))
            asked, reason = self._resolve(proposal)
        except BaseException as caught:
            self._carry_over(outcomes)
            return self._fail(caught, "policy")
        self._state = state
        self._asked = asked
        target = self._wanted()
        if self._closed:
            target = min(target, self._effective)
        return self._move(target, reason)

    def set_ceiling(self, ceiling: int) -> Adjustment:
        """Take a new ceiling: the limit is what the policy last asked for, within it.

        After `close()` the limit never rises.
        """
        require_int(ceiling, "ceiling", minimum=_MINIMUM)
        self._ceiling = ceiling
        self._nominal = self._nominal_under(ceiling)
        target = min(self._effective, ceiling) if self._closed else self._wanted()
        return self._move(target, "ceiling-changed")

    def idle(self) -> Adjustment:
        """End any overclock because the controller has nothing queued or running."""
        return self._move(self._end_overclock(), "idle")

    def close(self) -> Adjustment:
        """End any overclock for shutdown; later evaluations can only lower the limit."""
        self._closed = True
        return self._move(min(self._effective, self._nominal), "shutdown")

    def _carry_over(self, outcomes: Mapping[OutcomeClass, int]) -> None:
        """Give a failed evaluation's outcomes back to the next one."""
        for outcome, count in outcomes.items():
            self._outcomes[outcome] = self._outcomes.get(outcome, 0) + count

    def _nominal_under(self, ceiling: int) -> int:
        return ceiling if self._policy_nominal is None else min(self._policy_nominal, ceiling)

    def _wanted(self) -> int:
        """The last ask, or nominal, within the ceiling."""
        return min(self._ceiling, self._nominal if self._asked is None else self._asked)

    def _end_overclock(self) -> int:
        """Forget an ask above the policy's nominal value; return the limit that leaves."""
        if (
            self._asked is not None
            and self._policy_nominal is not None
            and self._asked > self._policy_nominal
        ):
            self._asked = None
        return min(self._effective, self._nominal)

    def _resolve(self, proposal: object) -> tuple[int | None, str]:
        """What the policy asks for after this proposal, and the proposal's reason."""
        match proposal:
            case Keep():
                asked = self._asked
            case Nominal():
                asked = None
            case SetCapacity():
                asked = max(_MINIMUM, _require_capacity(proposal.capacity))
            case _:
                raise TypeError(
                    f"proposal must be Keep, Nominal or SetCapacity, got {type(proposal).__name__}"
                )
        return asked, _require_reason(proposal.reason)

    def _move(self, target: int, reason: str, error: Exception | None = None) -> Adjustment:
        previous, self._effective = self._effective, target
        return Adjustment(self._nominal, previous, target, reason, error)

    def _fail(self, caught: BaseException, what: str) -> Adjustment:
        """Back to nominal, never upward, keeping the policy's last good state.

        The limit is lowered first; an exception that stops the program is then
        re-raised.
        """
        target = self._end_overclock()
        if isinstance(caught, _STOPS):
            self._effective = target
            raise caught
        if isinstance(caught, Exception):
            error = caught
        else:
            # Synchronous code cannot be cancelled from outside, so this is the
            # caller's own bug and must not reach the task that samples.
            error = RuntimeError(f"the adaptive {what} raised {type(caught).__name__}")
            error.__cause__ = caught
        return self._move(target, f"{what}-failed", error)


def _require_policy(policy: object) -> None:
    usable = {
        "__call__": callable(policy),
        "nominal": hasattr(policy, "nominal"),
        "evaluate_every": hasattr(policy, "evaluate_every"),
        "check": callable(getattr(policy, "check", None)),
        "initial_state": callable(getattr(policy, "initial_state", None)),
    }
    if is_async(policy):
        raise TypeError("adaptive must be a plain callable, not an async one")
    # Members first: a bare function is callable and lacks all the others.
    for member in ("nominal", "evaluate_every", "check", "initial_state", "__call__"):
        if not usable[member]:
            raise TypeError(
                f"adaptive must be an AdaptiveCapacityPolicy; {member} is missing or unusable "
                "(wrap a plain function with adaptive_policy)"
            )


# What user code returns is checked at run time, whatever its annotations promise.
def _require_outcome(value: object) -> OutcomeClass:
    discard_coroutine(value)
    if not isinstance(value, str) or value not in _OUTCOMES:
        raise ValueError(f"classify must return an OutcomeClass, got {describe(value):.40}")
    return cast("OutcomeClass", value)


def _require_messages(value: object) -> tuple[str, ...]:
    discard_coroutine(value)
    # A bare string is a sequence too, and would warn once per character.
    if isinstance(value, str | bytes) or not isinstance(value, Sequence):
        raise TypeError(f"check must return a sequence of messages, got {type(value).__name__}")
    return tuple(cast("Sequence[str]", value))


def _require_capacity(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"capacity must be an int, got {type(value).__name__}")
    return value


def _require_reason(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"reason must be a str, got {type(value).__name__}")
    return value


def _unpack(answer: object) -> tuple[Any, object]:
    discard_coroutine(answer)
    if isinstance(answer, tuple):
        pair = cast("tuple[object, ...]", answer)
        if len(pair) == 2:
            return pair[0], pair[1]
        raise TypeError(f"a policy must return (state, proposal), got {len(pair)} values")
    raise TypeError(f"a policy must return (state, proposal), got {type(answer).__name__}")
