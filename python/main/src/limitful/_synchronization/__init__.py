"""Cross-instance coordination: the provider contract, and the in-process provider.

How a controller uses this
--------------------------
At construction, before any work is accepted:

    require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")

For each job:

1. Build one `ClaimIdentity` (see the second warning below). A grouped
   controller sends the group in `group`, its limit in `limit` and the ceiling in
   `global_limit`.
2. Take `changed = scope.wait_changed()` as a task *before* claiming, so that a
   release between the denial and the wait is not lost. Cancel it on a grant.
3. `await scope.claim(...)` before launching the reserved job.
   A `GrantedClaim` means start. A `DeniedClaim` means keep the job queued (this
   is queue time: queue-wait timeout and deadline apply), then wait: for
   `changed`, or `retry_in` seconds on the controller's own clock. Ask again with
   the same identity; only grants are remembered.
4. `await scope.release(GrantedClaim(identity=...))` once, when the job's work
   has really ended, not when its caller stopped waiting. Release in the job's
   own `finally`, never in a task that can be cancelled before its first step.

Cancelling a pending `claim` leaves the outcome unknown: a backend may already
have committed it. Release the identity anyway; releasing an unknown claim does
nothing. The same holds when a claim raises or times out.

A backend error from `claim` or `release` never reaches a job's caller: continue
on the local share and release the identity after recovery (D-199, D-208). The
first warning below is the exception.

A rate claim also sets `period`, `strategy` and `epoch` (the controller's count
of `update()` calls, starting at 1). `InMemorySynchronization` does not grant
rate claims yet.

Three things that are easy to get wrong
---------------------------------------
- **A closed provider is not an outage.** `claim` then raises
  `ControllerClosedError`: the application closed the provider before the
  controller. Fail the job with it; continuing on a local share would let every
  controller run the full limit. A `ValueError` from `claim` is the same kind of
  wiring mistake.
- **Identities must never repeat.** Use a random `instance_incarnation` per
  controller and a `reservation` that is never reused. Names and job ids can
  repeat, and a repeated identity is granted without being counted.
- **There is no fairness between controllers.** A release wakes every waiter and
  the first to claim wins, so a controller that claims again at once can keep a
  busy scope while another's jobs time out.

On `aclose`, release every claim still held, cancel pending `wait_changed`
tasks, and never close the provider: it is borrowed.
"""

from ._capabilities import (
    GROUPED_CAPABILITIES,
    LOOSE_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
    require_capabilities,
)
from ._memory import InMemorySynchronization
from ._types import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    ProviderSnapshot,
    ScopeStatus,
    SynchronizationClaim,
    SynchronizationProvider,
    SynchronizationScope,
)

__all__ = [
    "GROUPED_CAPABILITIES",
    "LOOSE_CAPABILITIES",
    "RATE_CAPABILITIES",
    "THROUGHPUT_CAPABILITIES",
    "Capability",
    "ClaimDecision",
    "ClaimIdentity",
    "DeniedClaim",
    "GrantedClaim",
    "InMemorySynchronization",
    "ProviderSnapshot",
    "ScopeStatus",
    "SynchronizationClaim",
    "SynchronizationProvider",
    "SynchronizationScope",
    "require_capabilities",
]
