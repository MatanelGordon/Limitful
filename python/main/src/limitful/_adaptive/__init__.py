"""Opt-in adaptive capacity: the policy surface and the engine controllers drive.

A policy proposes an effective limit; `AdaptiveEngine` validates it, clamps it
to `1..ceiling`, and keeps the policy's state. The engine has no clock, timer or
task, and never emits: every call that may move the limit returns an
`Adjustment`.

How a controller uses this
--------------------------
`_driver.AdaptiveDriver` does steps 2 to 6; a controller plugs into that and
does not call the engine's methods itself.

Only when `adaptive=` is given; without it there is no engine and `classify` is
never called.

1. In `__init__`:
   `engine = AdaptiveEngine(adaptive, ceiling=N, classify=classify)`, then
   `for message in engine.check():`
   `    warnings.warn(message, LimitfulWarning, stacklevel=2)`.
   The gate starts at `engine.effective` (not at `N`).
2. When a job that ran ends: `engine.record("success")`, or
   `apply(engine.record_failure(error))` with the job's own exception or stage
   `TimedOutError`. Apply it BEFORE the freed slot goes to the next job, so a
   fallback governs that start. Record nothing for a cancelled job or a rejected
   submission.
3. From the first submission, while anything is queued or running, every
   `engine.interval` seconds on the controller's clock, outside any critical
   section:

       try:
           adjustment = engine.evaluate(now=clock.now(), utilization=u, queued=q)
       finally:
           gate.limit = engine.effective
       apply(adjustment)

   `q` is the queue length and `u` is defined below. The `finally` matters (and
   belongs around `record_failure` too): `KeyboardInterrupt`, `SystemExit` and
   `GeneratorExit` from user code propagate after the engine lowered the limit.
4. At a sampling tick that finds nothing queued or running:
   `apply(engine.idle())` and stop sampling. Not at the instant the count
   reaches zero: a momentary zero must not end an overclock and cost a cooldown.
5. On a live change of the limit: `apply(engine.set_ceiling(limit))`. The
   result is what the policy last asked for within the new ceiling, so it can
   rise back towards that ask; after `close()` it never rises.
6. When shutdown starts: `apply(engine.close())`. A drain may keep sampling;
   the limit can then only go down.

`apply(adjustment)` does three things in this order: write `adjustment.current`
into the gate, emit `adjustment.events(name, clock.now())`, and only THEN
dispatch if the limit rose, re-reading state because a listener may have
submitted, closed or changed the limit. Dispatching first would put the
`JobStarted` events of a raise before its `EffectiveLimitChanged`.

What the integration must also hold to
--------------------------------------
- `utilization` is in flight over `engine.effective` for a rate controller. For
  a throughput controller it is 1.0 whenever the queue head is blocked only by
  this limit, and otherwise the share of the effective limit in use, defined per
  strategy. Measure it after eligible work has been dispatched.
- Throughput: a head job whose cost exceeds the effective limit but not the
  ceiling must not stall forever. Let it start when the window is untouched, and
  reject `cost > ceiling` at submission.
- Until the owner decides how a divided share and `nominal` combine, refuse
  `adaptive=` together with `synchronization=` at construction.
- A dynamic group needs one engine per child, with `check()` at its creation.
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
