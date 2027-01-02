"""`DefaultOverclockPolicy`: go to the ceiling under sustained demand, then rest.

The policy is in one of three phases, all carried in its state:

- normal: it proposes nominal. Samples that are saturated (work queued and at
  least 90% of the limit in use) build a dwell; once it has lasted
  `enter_after`, the policy proposes the ceiling.
- overclocked: it keeps the ceiling. It returns to nominal when the use has
  stayed at or below nominal for `exit_after`, at the last sample that fits in
  `max_duration`, on safety pressure above 0.8, on a throttled or overloaded
  outcome, or when the controller has already put the limit back. A stale or
  invalid safety signal raises instead, so the controller reports it.
- cooling down: for `cooldown` after an overclock ended it proposes nominal.

It never proposes below nominal: backing off is a custom policy's job.
"""

import math
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from datetime import timedelta
from numbers import Real

from .._errors import describe
from .._options import require_int
from .._time import duration_seconds
from ._values import (
    AdaptiveSample,
    CapacityProposal,
    Keep,
    Nominal,
    SetCapacity,
    discard_coroutine,
    is_async,
    nominal_warnings,
)

# Entry needs at least 0.9 x nominal in use and exit at most 1.0 x nominal, so the
# ranges overlap. The queue condition, the dwells and the cooldown prevent flapping.
_SATURATED = 0.9
# The neutral page's "above 80 percent" guidance for significant safety pressure.
_VETO_ABOVE = 0.8
# Samples further apart than this many intervals say nothing about the time
# between them (the controller was idle, or the policy failed), so a dwell restarts.
_GAP_INTERVALS = 1.5
_NOISE = 1e-9


@dataclass(frozen=True, slots=True)
class _State:
    seen_at: float | None = None
    # Since when the load has been saturated (normal) or unneeded (overclocked).
    dwell_since: float | None = None
    entered_at: float | None = None
    cooling_until: float = -math.inf


def _lasted(at: float, since: float, span: float | timedelta, *, past: bool = False) -> bool:
    """Whether `span` has been reached at `at`, or with `past`, been exceeded."""
    seconds = duration_seconds(span, "span")
    return at - since > seconds + _NOISE if past else at - since >= seconds - _NOISE


def _judge(pressure: object) -> str | None:
    """Why this safety reading forbids going above nominal, if it does."""
    if pressure is None:
        return "safety-signal-stale"
    if discard_coroutine(pressure):
        raise TypeError("safety returned a coroutine; it must be a plain function")
    if (
        isinstance(pressure, bool)
        or not isinstance(pressure, Real)
        or not 0 <= float(pressure) <= 1
    ):
        raise ValueError(
            f"safety must return a number from 0 to 1, or None; got {describe(pressure):.40}"
        )
    return "safety-veto" if float(pressure) > _VETO_ABOVE else None


@dataclass(frozen=True, slots=True, kw_only=True)
class DefaultOverclockPolicy:
    """The opt-in preset: overclock from `nominal` to the ceiling while demand is sustained.

    These numbers are provisional v1 defaults, not options. A sample is
    saturated with work queued and at least 0.9 of the limit in use. A `safety`
    reading above 0.8 vetoes. Samples more than 1.5 intervals apart restart the
    dwell. An overclock ends at the last sample that fits in `max_duration`: up
    to one interval early, and over it at most by the lateness of one sample.
    `cooldown` counts from when it ended.

    `safety` returns 0 to 1, or `None` when stale. Any other value, and `None`
    during an overclock, is reported as a policy failure.
    """

    nominal: int
    enter_after: float | timedelta
    exit_after: float | timedelta
    max_duration: float | timedelta
    cooldown: float | timedelta
    safety: Callable[[], float | None] | None = None
    evaluate_every: float | timedelta = 1.0

    def __post_init__(self) -> None:
        require_int(self.nominal, "nominal", minimum=1)
        for name in ("enter_after", "exit_after", "max_duration", "cooldown", "evaluate_every"):
            duration_seconds(getattr(self, name), name)
        if self.safety is not None and not callable(self.safety):
            raise TypeError(f"safety must be a function or None, got {type(self.safety).__name__}")
        if is_async(self.safety):
            raise TypeError("safety must be a plain function, not an async one")

    def check(self, ceiling: int) -> Sequence[str]:
        """Warnings for no room to overclock, or an overclock shorter than one interval."""
        found = nominal_warnings(self.nominal, ceiling)
        longest = duration_seconds(self.max_duration, "max_duration")
        interval = duration_seconds(self.evaluate_every, "evaluate_every")
        if longest < interval:
            found += (
                f"max_duration={longest:g}s is shorter than evaluate_every={interval:g}s: "
                "an overclock can only end at a sample, so it lasts a whole interval",
            )
        return found

    def initial_state(self) -> object:
        """The state before the first sample."""
        return _State()

    def __call__(self, state: object, sample: AdaptiveSample, /) -> tuple[object, CapacityProposal]:
        """Answer one sample; a pure function of `state`, `sample` and `safety`."""
        if not isinstance(state, _State):
            raise TypeError("state must come from this policy's initial_state() or a previous call")
        at = sample.at
        interval = duration_seconds(self.evaluate_every, "evaluate_every")
        last_seen = state.seen_at
        if last_seen is not None and at - last_seen > _GAP_INTERVALS * interval + _NOISE:
            state = replace(state, dwell_since=None)
        state = replace(state, seen_at=at)
        doubt = self._doubt(sample)
        if state.entered_at is None:
            return self._while_normal(state, sample, doubt)
        if sample.effective > sample.nominal:
            if doubt == "safety-signal-stale":
                raise ValueError("safety returned None: the signal went stale during an overclock")
            return self._while_overclocked(state, state.entered_at, sample, doubt)
        # A failure, an idle period or a shutdown already took the limit back,
        # at the latest one interval after the overclock was last seen.
        ended_at = at if last_seen is None else min(at, last_seen + interval)
        until = ended_at + duration_seconds(self.cooldown, "cooldown")
        state = _State(seen_at=at, cooling_until=until)
        if at < until - _NOISE:
            return state, Nominal("overclock-ended")
        return self._while_normal(state, sample, doubt)

    def _doubt(self, sample: AdaptiveSample) -> str | None:
        """Why this sample must not be above nominal, if anything says so."""
        if self.safety is not None:
            doubt = _judge(self.safety())
            if doubt is not None:
                return doubt
        if sample.outcomes.get("throttled", 0) or sample.outcomes.get("overloaded", 0):
            return "dependency-pressure"
        return None

    def _while_overclocked(
        self, state: _State, entered_at: float, sample: AdaptiveSample, doubt: str | None
    ) -> tuple[_State, CapacityProposal]:
        at = sample.at
        ended = doubt
        dwell_since = None
        interval = duration_seconds(self.evaluate_every, "evaluate_every")
        # Waiting for the next sample would pass the longest duration even if it is on time.
        if ended is None and _lasted(at + interval, entered_at, self.max_duration, past=True):
            ended = "max-duration"
        elif ended is None and sample.utilization <= sample.nominal / sample.effective:
            dwell_since = at if state.dwell_since is None else state.dwell_since
            if _lasted(at, dwell_since, self.exit_after):
                ended = "demand-dropped"
        if ended is None:
            return replace(state, dwell_since=dwell_since), Keep("overclocked")
        until = at + duration_seconds(self.cooldown, "cooldown")
        return _State(seen_at=at, cooling_until=until), Nominal(ended)

    def _while_normal(
        self, state: _State, sample: AdaptiveSample, doubt: str | None
    ) -> tuple[_State, CapacityProposal]:
        at = sample.at
        rest = replace(state, dwell_since=None)
        if at < state.cooling_until - _NOISE:
            return rest, Nominal("cooling-down")
        if doubt is not None:
            return rest, Nominal(doubt)
        if sample.maximum <= sample.nominal:
            return rest, Nominal("no-headroom")
        if sample.queued <= 0 or sample.utilization < _SATURATED:
            return rest, Nominal("steady")
        since = at if state.dwell_since is None else state.dwell_since
        # A dwell is positive, so the first saturated sample can never enter.
        if since < at and _lasted(at, since, self.enter_after):
            entered = _State(seen_at=at, entered_at=at)
            return entered, SetCapacity(sample.maximum, "sustained-demand")
        return replace(state, dwell_since=since), Nominal("saturation-dwell")
