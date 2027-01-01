"""Opt-in adaptive capacity: the policy surface and the engine controllers drive.

A policy proposes an effective limit; `AdaptiveEngine` validates it, clamps it
to `1..ceiling`, and keeps the policy's state. The engine has no clock, timer or
task, and never emits: every call that may move the limit returns an
`Adjustment`.

How a controller uses this
--------------------------
Only when `adaptive=` is given; without it there is no engine and `classify` is
never called.

1. In `__init__`:
   `engine = AdaptiveEngine(adaptive, ceiling=N, classify=classify)`, then
   `for message in engine.check():`
   `    warnings.warn(message, LimitfulWarning, stacklevel=2)`.
   The gate starts at `engine.effective` (not at `N`).
2. When a job that ran ends: `engine.record("success")`, or
   `apply(engine.record_failure(error))` with the job's own exception or stage
   `TimedOutError`. Record nothing for a cancelled job or a rejected submission.
3. From the first submission, while anything is queued or running, every
   `engine.interval` seconds on the controller's clock, outside any critical
   section: `apply(engine.evaluate(now=clock.now(), utilization=u, queued=q))`,
   where `u` is the share of `engine.effective` in use (in flight, or credits
   consumed this period) and `q` is the queue length.
4. When nothing is queued or running: stop sampling and `apply(engine.idle())`.
5. On a live change of the limit: `apply(engine.set_ceiling(limit))`.
6. When shutdown starts: `apply(engine.close())`. A drain may keep sampling;
   the limit can then only go down.

`apply(adjustment)` writes `adjustment.current` into the gate (dispatching if it
rose) and only then emits `adjustment.events(name, clock.now())`.
"""

from ._engine import AdaptiveEngine, Adjustment
from ._overclock import DefaultOverclockPolicy
from ._values import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    CapacityProposal,
    Keep,
    Nominal,
    SetCapacity,
    adaptive_policy,
)

__all__ = [
    "AdaptiveCapacityPolicy",
    "AdaptiveEngine",
    "AdaptiveSample",
    "Adjustment",
    "CapacityProposal",
    "DefaultOverclockPolicy",
    "Keep",
    "Nominal",
    "SetCapacity",
    "adaptive_policy",
]
