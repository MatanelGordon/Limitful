"""Cross-instance coordination: the provider contract, and the in-process provider.

How a controller uses this
--------------------------
At construction, before any work is accepted:

    require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")

A scope that is given to one kind of controller is not given to another (see
"What a scope does not do").

The watcher
~~~~~~~~~~~
One task per controller and scope, started before the first claim and cancelled
on `aclose`:

    while True:
        await scope.wait_changed()   # registers again in the step it wakes
        changed.set()                # the asyncio.Event the claim loop waits on

Give it one loop turn (`await asyncio.sleep(0)`) before the first claim. A scope
registers a waiter before its first suspension, so a watcher that has had its
turn misses no change; one created right before a claim, or after a denial, does.
If `wait_changed` raises, back off and call it again.

Claiming
~~~~~~~~
Claim for the job at the head of the queue only, never for every queued job.

1. `changed.clear()`, then claim with a new identity. `instance_incarnation` is a
   random value per controller object and `reservation` is a number it never
   reuses: names and job ids can repeat, and a repeated identity is answered with
   the earlier grant without being counted. A grouped controller sends the group
   in `group`, its limit in `limit` and the ceiling in `global_limit`; a rate
   controller sends `rate=ThroughputRule(...)`.
2. Granted: launch. If the job timed out or was cancelled meanwhile, or the
   controller is closing, release the claim instead.
3. Denied: the job stays queued (queue time: queue-wait timeout and deadline
   apply). Wait for `changed`, and when the denial says `"at"`, for whichever
   comes first of `changed` and `retry_in` seconds on the controller's own clock.
   A wake-up is only a hint: claim again, with a NEW `reservation`, because a
   provider may repeat its first answer, denials included. Reuse an identity only
   to retry an uncertain claim, one whose answer never arrived.

Releasing
~~~~~~~~~
Release a concurrency claim once, when the job's work has really ended, not when
its caller stopped waiting. A rate claim is released only if the job never
started (`ThroughputRule`).

After a release, let three loop turns pass (`await asyncio.sleep(0)`, three
times) before claiming again, so that a woken controller reaches its claim
first. With two, one controller took every slot until its queue was empty.

Tasks
~~~~~
Claims and releases run in tasks the controller owns and nobody cancels (create
them with `context=context_without_job()`). The task that claims also handles the
answer. A release awaited in the job's own `finally` is interrupted by a second
cancellation; a release sent while its claim is still on the wire can overtake
it, and the claim then commits with no owner. So a job withdrawn while its claim
is in flight lets the claim finish (the backend timeout bounds it) and releases
on a grant.

Errors from `claim`
~~~~~~~~~~~~~~~~~~~
- `ControllerClosedError`: the application closed the provider before the
  controller. Fail the job and stop the watcher. This is not an outage:
  continuing on a local share would let every controller run the full limit.
- `ValueError` itself: a wiring mistake. Fail the job.
- Any other exception except `CancelledError`, a subclass of `ValueError` such as
  a decode error included: an outage. Continue on the local
  share, about `limit / max(1, status().live_instances)` and never below one,
  and count the jobs already running against it. The claim is uncertain: release
  or reconcile its identity only after recovery (`status().state == "healthy"`),
  never straight away.

A loose scope may also offer `local_share(limit)`, its split of a limit with
zero for an instance that gets none, and `is_ready()` with `async ready()`, which
holds a rate controller's first start until the count is known.

A backend error from `claim` or `release` never reaches a job's caller (D-199).

Closing
~~~~~~~
Release every claim held; `_wait_closed` returns only after every claim and
release task has ended. Cancel the watcher, and never close the provider: it is
borrowed.

What a scope does not do
~~~~~~~~~~~~~~~~~~~~~~~~
- **No fairness.** A release wakes every waiter and the first to claim wins. The
  yield above gives the others a turn on one loop; it is not a queue, and across
  processes the releaser may still win.
- **No mixing of controller kinds.** An ungrouped claim is checked against every
  claim of the scope, a grouped one only against its group and its ceiling, so
  grouped jobs can fill a scope that an ungrouped controller then cannot enter.
  Use separate scope names.
- **No agreement on limits.** Each claim is checked against its own limit. Where
  two controllers give different ones, the total can exceed the lower limit, and
  that controller is denied until the total drops below its own.
- **No rate claims in memory yet.** `InMemorySynchronization` refuses them.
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
    ThroughputRule,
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
    "ThroughputRule",
    "require_capabilities",
]
