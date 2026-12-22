# DynamicGroupController

> **Status: draft.** Accepted as the next utility to build
> ([D-160](../decisions.md#d-160-roadmap-order-dynamic-group-controller-then-shared-job-options-then-supervision-then-outcome-classification)),
> and its public name is accepted by
> [D-229](../decisions.md#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller).
> Per-group rate-versus-throughput selection is accepted by
> [D-230](../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy).
> Signatures and several safeguards below are not committed. Resolved decisions
> are marked with their `D-nnn`; everything else is in
> [Open items](#open-items).

**Responsibility.** Create and manage **one rate or throughput controller per
dynamic group** — tenant, API key, IP address, customer, shard — from a
caller-supplied group selector and group configuration, with mandatory bounds on
how many groups may exist and how long an idle group survives.

This is the missing piece between a single controller and
[`GroupedRateController`](./grouped-rate-controller.md): groups are static and
defined upfront ([D-060](../decisions.md#d-060-groups-are-static)), but tenants,
API keys, and IP addresses are discovered at runtime and unbounded in principle.

- [Why this exists](#why-this-exists)
- [Scope](#scope)
- [Public behavior](#public-behavior)
- [Group lifecycle](#group-lifecycle)
- [Mandatory safeguards](#mandatory-safeguards)
- [Aggregate exposure — read this before shipping](#aggregate-exposure--read-this-before-shipping)
- [Defaults](#defaults)
- [Advanced options](#advanced-options)
- [Lifecycle, cancellation, and disposal](#lifecycle-cancellation-and-disposal)
- [Composition](#composition)
- [Invariants](#invariants)
- [Events and metrics](#events-and-metrics)
- [Test coverage](#test-coverage)
- [Open items](#open-items)

## Why this exists

Per-tenant, per-API-key, and per-IP limiting is the most common real-world
limiter requirement, and today Limitful cannot express it: the caller would have
to pre-declare every tenant as a static group. The keyed-limiter demand is
externally validated — Rust's [Governor](https://docs.rs/crate/governor/latest)
ships a keyed limiter as a first-class feature — and the pattern maps cleanly
onto every target language
([D-120](../decisions.md#d-120-dynamicgroupcontroller-creates-one-controller-per-dynamic-key)).

Chosen over framework adapters and a QoS partition utility because it unlocks the
most real workloads without coupling core code to any web framework, and without
a scheduler redesign ([D-160](../decisions.md#d-160-roadmap-order-dynamic-group-controller-then-shared-job-options-then-supervision-then-outcome-classification)).

**The honest cost:** keys are frequently attacker-controlled. A client sending a
random API key per request would otherwise grow memory without bound. Idle expiry
and a maximum key count are therefore **mandatory configuration, not options**
([D-121](../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)).

## Scope

| Owns | Does not own |
| --- | --- |
| Resolving an item to a group key through a caller-supplied selector | Static group routing ([grouped-rate-controller.md](./grouped-rate-controller.md)) |
| Creating a rate or throughput child from that group's `limit` and `per` | Arbitrary child-controller factories or composed child policies ([D-230](../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)) |
| Idle expiry, maximum active groups, and eviction | Per-group retry policy ([retry-decorator.md](./retry-decorator.md)) |
| Eviction safety and lifecycle metrics | A shared concurrency ceiling unless one is configured ([see below](#aggregate-exposure--read-this-before-shipping)) |
| Per-group and aggregate snapshots | Cross-process group coordination unless a provider is supplied |

The dynamic group controller is a **lifecycle manager**, not a scheduler. It
holds no queue, no slots, and no pacing state of its own. Every admission
decision belongs to the child controller created for that group, which keeps all
existing queue, timeout, and cancellation guarantees intact without restating
them.

## Public behavior

> Illustrative pseudocode. No public API signature is committed yet.

```text
# Level 0 — concurrency per dynamic group
controller = dynamicGroupController({
  groupBy:        request => request.apiKey,
  configureGroup: _ => ({ limit: 10, per: null }),
  idleTimeToLive: minutes(10),      # mandatory
  maxActiveGroups: 10_000,          # mandatory
})

result = await controller.run(request, () => handle(request))

# Level 1 — policy and advanced options derived from the group
controller = dynamicGroupController({
  groupBy: request => request.tenantId,
  configureGroup: tenantId => ({
    limit: limitFor(tenantId),
    per: null,
    maxQueued: queueSizeFor(tenantId),
    overflow: reject,
    timeouts: tenantTimeouts,
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
  onGroupEvicted: group => metrics.increment("limitful.group.evicted", group),
})

# Level 2 — throughput per group plus a global concurrency ceiling
controller = dynamicGroupController({
  groupBy: request => request.clientIp,
  configureGroup: _ => ({
    limit: 100,
    per: seconds(1),
    strategy: slidingWindow,
  }),
  idleTimeToLive: minutes(2),
  maxActiveGroups: 50_000,
  globalCeiling:  200,              # strongly recommended — see aggregate exposure
})
```

`limit` has policy-specific meaning. When `per` is absent or `null`, it is the
group's concurrency ceiling and the child behaves as a `RateController`. When
`per` is a duration, `limit` is the number of credits available in that period
and the child behaves as a [`ThroughputController`](./throughput-controller.md).
A throughput group must also choose its strategy; no fixed-window default is
implied ([D-230](../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)).

Both variants accept the queue, overflow, timeout, clock, scheduler, priority,
synchronization, and adaptive-capacity configuration they share. Owner-level
clock and scheduler values are child defaults; a group may override them for its
child without changing the owner's idle-lifetime clock. Throughput-only spacing
and quota options exist only when `per` is a duration. The group selector and
configuration callback are **pure, cheap, synchronous, and free of I/O**. The
selector runs on every submission; configuration runs exactly once per child
creation. An evicted group that later returns is configured again before its new
child is created.

## Group lifecycle

```mermaid
stateDiagram-v2
  [*] --> Absent

  Absent --> Admitting: submission resolves a new group
  Admitting --> Active: under maxActiveGroups, controller created
  Admitting --> Refused: at maxActiveGroups and nothing is evictable

  Active --> Active: further submissions reuse this controller
  Active --> Idle: no queued work, no work in flight

  Idle --> Active: a new submission arrives for this group
  Idle --> Evictable: idle longer than idleTimeToLive
  Evictable --> Active: a new submission arrives before eviction completes

  Evictable --> Disposing: eviction selected
  Disposing --> Absent: controller disposed, eviction event emitted

  Refused --> [*]

  note right of Idle
    Idle means empty, not merely quiet.
    Queued or in-flight work keeps a group Active
  end note
  note right of Refused
    Announced to the caller as a rejection.
    A live group is never evicted to make room - INV-1
  end note
```

Only a group whose child holds **no queued work and nothing in flight** is ever
idle, and only an idle group can be evicted
([D-122](../decisions.md#d-122-eviction-never-discards-live-work)). Eviction
disposes the controller through its normal disposal path, so there is nothing to
drain by construction.

Resolution of an existing group is a lookup on the hot path and must not take the
dynamic controller's creation lock. Creation, eviction, and the at-capacity
decision are the only operations that synchronize.

## Mandatory safeguards

All four are required, because the failure mode they prevent is
attacker-triggered memory growth
([D-121](../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)).

| Safeguard | Rule |
| --- | --- |
| **Idle time-to-live** | Required. An idle group — empty queue, nothing in flight — becomes evictable after this duration. There is no "never expire" setting |
| **Maximum active groups** | Required, finite. Reaching it is an **announced rejection** of the new submission, never an eviction of a live group |
| **Eviction metrics** | Evictions, refusals, active-group count, and high-water mark are always observable, never debug-only |
| **Explicit disposal** | Disposing the dynamic group controller disposes every live child under its chosen shutdown mode ([D-124](../decisions.md#d-124-dynamic-group-controller-disposal-propagates-and-evictions-are-observable)) |

### What happens at `maxActiveGroups`

```mermaid
flowchart TD
  SUB["Submission arrives"] --> SEL["Group selector resolves a group"]
  SEL --> HIT{"Group already active?"}
  HIT -->|"yes"| DELEG["Delegate to that group's controller"]
  HIT -->|"no"| CAP{"Active groups below maxActiveGroups?"}

  CAP -->|"yes"| NEW["Configure, create, and delegate"]
  CAP -->|"no"| SWEEP{"Any group currently evictable?"}

  SWEEP -->|"yes"| EV["Evict idle groups, then create and delegate"]
  SWEEP -->|"no"| REJ["Reject this submission - announced, with a distinct at-capacity reason"]

  DELEG --> CTRL["Normal admission: queue, timeouts, cancellation - unchanged"]
  NEW --> CTRL
  EV --> CTRL
```

Rejecting the newcomer rather than evicting an active group is forced by
[INV-1](../architecture.md#invariants): evicting a controller with queued work
would drop that work unannounced. The rejection carries its own reason code,
distinct from a full queue, so an operator can tell "this tenant is overloaded"
from "we are tracking too many tenants"
([D-123](../decisions.md#d-123-at-capacity-refusal-is-distinct-from-queue-overflow)).

## Aggregate exposure — read this before shipping

**Per-group controllers are independent by default.** If every group is
concurrency-controlled, worst-case total concurrency is
`maxActiveGroups × largestGroupLimit`. With the first example above that is
10,000 × 10 = 100,000 concurrent operations. A throughput-controlled group does
not bound in-flight work at all, so the controller's aggregate concurrency is
unbounded unless `globalCeiling` is configured.

This is exactly the arrangement rejected for `GroupedRateController`
([S-005](../decisions.md#s-005-fully-independent-groups-summing-to-total-concurrency)),
and it is not acceptable as an undocumented default. Two things follow
([D-123](../decisions.md#d-123-at-capacity-refusal-is-distinct-from-queue-overflow)):

1. **An optional `globalCeiling` across all groups is part of the first version**,
   not a later addition. When set, a submission needs both its group's permission
   and a global slot, reusing `GroupedRateController`'s shared-ceiling semantics
   ([D-186](../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)).
2. **Aggregate exposure is reported in the snapshot** as either bounded by the
   configured ceiling, computed from rate-group limits, or explicitly unbounded
   when any throughput group exists without a global ceiling.

Whether `globalCeiling` should be *mandatory* — which would make the safe
configuration the only configuration, consistent with how idle TTL and
`maxActiveGroups` are handled — is an [open item](#open-items). The argument for
mandatory is strong and the argument against is ergonomic only.

## Defaults

| Option | Default | Notes |
| --- | --- | --- |
| `groupBy` selector | **Required** | Pure, cheap, synchronous, no I/O |
| `configureGroup` | **Required** | Receives the group key; returns `limit`, nullable `per`, policy-specific options, and common controller configuration |
| `idleTimeToLive` | **Required** | No "never expire" value exists ([D-121](../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)) |
| `maxActiveGroups` | **Required**, finite | Same |
| `globalCeiling` | Not set | Strongly recommended; see [aggregate exposure](#aggregate-exposure--read-this-before-shipping) |
| A child's `maxQueued` | `32` | Smaller than a standalone queue's 1024 because it is multiplied by `maxActiveGroups` ([D-240](../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |
| Eviction sweep timing | Lazy, on access, plus the owning controller's existing sampling | No dedicated polling timer ([D-122](../decisions.md#d-122-eviction-never-discards-live-work)) |
| Controller shutdown mode | Inherited from the dynamic group controller's disposal call | Propagated to every live child |
| Clock and scheduler | System implementations | Injectable once on the owner and used for lifecycle plus child defaults ([D-103](../decisions.md#d-103-the-clock-is-public-api)) |
| Synchronization provider | None | Group state is process-local unless a provider is supplied in its configuration |

Four required inputs is more ceremony than any other Limitful utility, and that
is deliberate: two of them exist solely to make the memory bound explicit. This
is the one place the library prefers an explicit choice over a friendly default
([design-principles.md § What "simple" costs](../design-principles.md#what-simple-costs)).

## Advanced options

| Option | Shape | Effect |
| --- | --- | --- |
| `globalCeiling` | number | Shared concurrency ceiling across all groups and both child policies |
| `onGroupCreated` / `onGroupEvicted` / `onGroupRefused` | callbacks | Raw lifecycle events per group key |
| Common controller configuration | queue, overflow, timeouts, clock, scheduler, priority, synchronization, adaptation | Available to both rate and throughput group variants; child clock and scheduler override owner defaults |
| Throughput-only configuration | strategy, minimum spacing, quota | Available only when `per` is a duration |
| Per-group configuration | derived inside `configureGroup` | Different policy and limits per tenant or key |
| Group normalization | `raw -> group key` | Case folding, IP prefix grouping, tenant aliasing |
| Owner clock and scheduler | injected | Determine lifecycle timing and provide child defaults; per-group overrides affect only the selected child |
| Synchronization provider and scope | injected | Shared per-group limits across instances ([synchronization-provider.md](./synchronization-provider.md)) |

## Lifecycle, cancellation, and disposal

- The dynamic group controller performs **no background work before its first submission**
  ([design-principles.md](../design-principles.md#functional-conventions)).
- **Disposal propagates.** Disposing the dynamic group controller stops
  accepting new groups and new submissions immediately
  ([INV-10](../architecture.md#invariants)), then disposes every live child
  controller under the chosen mode — drain or cancel-pending
  ([D-070](../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending)) —
  and returns only when all of them are disposed
  ([D-124](../decisions.md#d-124-dynamic-group-controller-disposal-propagates-and-evictions-are-observable)).
- **Cancellation and timeouts are entirely the per-group child's**, unchanged.
  The dynamic group controller adds no stage and no deadline of its own.
- At-capacity refusal, group-selector failure, and group-configuration failure
  all surface at submission before any child queue is involved.

## Composition

> Illustrative only.

```text
# Per-API-key concurrency, with retries outside so each attempt re-resolves its group
resilient = retry.wrap(
  request => controller.run(request, () => callApi(request)),
  { attempts: 3 })

# Per-tenant pacing instead of per-tenant concurrency
controller = dynamicGroupController({
  groupBy: r => r.tenantId,
  configureGroup: _ => ({
    limit: 100,
    per: seconds(1),
    strategy: slidingWindow,
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
})

# Per-tenant batching: the dynamic controller manages accumulators' controllers,
# not the accumulators themselves
```

**Choosing between this and `GroupedRateController`:**

| Use | When |
| --- | --- |
| `GroupedRateController` | The buckets are known upfront and few — tiers, priorities, queue classes |
| `DynamicGroupController` | The buckets are discovered at runtime and unbounded — tenants, API keys, IPs |

The first version does not accept a `GroupedRateController` or an arbitrary
composed controller as a child. Static grouping remains a separate outer or
inner composition performed explicitly by the caller.

## Invariants

- **No live group is ever evicted.** Only a group with an empty queue and nothing in
  flight is evictable ([INV-1](../architecture.md#invariants),
  [D-122](../decisions.md#d-122-eviction-never-discards-live-work)).
- **Active groups never exceed `maxActiveGroups`.**
- **At-capacity is announced**, never silent, and distinguishable from queue
  overflow ([INV-2](../architecture.md#invariants)).
- **One controller per live group** — concurrent first submissions for the same
  group create exactly one controller, and all of them use it.
- **`per` selects exactly one policy.** A duration creates a throughput child;
  omitted or `null` creates a rate child ([D-230](../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)).
- **Eviction disposes.** A removed group's controller is disposed, never
  abandoned for the garbage collector.
- **The dynamic group controller adds no per-group queue, slot, credit budget, or
  timeout stage**, so the selected child's guarantees hold unmodified
  ([INV-3](../architecture.md#invariants)).
- **Aggregate concurrency exposure is always reported** as bounded, computed, or
  explicitly unbounded.

## Events and metrics

Per-group: created with its selected policy, evicted, refused-at-capacity, plus
whatever the child emits, tagged with the group key. Aggregate snapshots report
active-group count, policy counts, high-water mark, eviction and refusal counts,
and bounded/computed/unbounded aggregate concurrency exposure.

**Group keys must not become unbounded metric labels.** An attacker-controlled
key is exactly the cardinality-explosion hazard that
[observability.md](../subsystems/observability.md) warns about: raw group keys
belong in events, while exported metrics use bounded dimensions and an exporter
allowlist.

## Test coverage

Case IDs `DGC-xxx` in
[testing.md § DynamicGroupController](../testing.md#dynamicgroupcontroller-dgc).
Every `QA-xxx` queue case must still pass through a dynamic group controller
unchanged — that proves the grouping layer adds no admission semantics.

## Open items

| Item | Status |
| --- | --- |
| Should `globalCeiling` be **mandatory** rather than recommended? | **Not decided, and consequential.** Mandatory makes the safe configuration the only one; optional keeps the simple path shorter |
| Is `idleTimeToLive` measured from last submission, or from the moment the controller became empty? | Not decided. They differ for a group with long-running work |
| Eviction selection when several groups are evictable and room is needed for one | Not decided. Candidates: oldest-idle first, or evict all evictable |
| Whether eviction may be preemptive — evicting idle groups before capacity is reached, to cap steady-state memory | Not decided |
| Whether a group's controller can be reconfigured without eviction when its policy or limits change | Not decided |
| Cross-instance dynamic groups: whether each group key becomes its own synchronization scope, and the cost of that at 10,000 groups | Not decided ([synchronization-provider.md](./synchronization-provider.md#open-design-questions)) |
| Whether group-key normalization is a separate seam or the caller's job inside `groupBy` | Not decided |
| Whether per-group *snapshots* are enumerable, given that enumerating 50,000 groups is itself a hazard | Not decided |
