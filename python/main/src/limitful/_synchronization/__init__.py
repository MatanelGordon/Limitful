"""Cross-instance coordination: the provider contract, and the in-process provider.

How a controller uses this
--------------------------
At construction, before any work is accepted:

    require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")

For each job:

1. Build one `ClaimIdentity`. `instance_incarnation` is a fresh random value per
   controller object, and `reservation` is a number the controller never reuses:
   names and job ids can repeat, and a repeated identity is answered with the
   earlier grant without being counted. A grouped controller sends the group in
   `group`, its limit in `limit` and the ceiling in `global_limit`.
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
on the local share and release the identity after recovery (D-199, D-208).
`ControllerClosedError` is different: the application closed the provider before
the controller, so fail the job with it instead of running unlimited.

A scope does not queue its waiters: a release wakes all of them and the first to
claim wins, so a controller that claims again at once can keep a busy scope.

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
