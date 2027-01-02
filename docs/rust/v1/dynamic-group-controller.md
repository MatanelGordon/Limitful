# DynamicGroupController

A limit per **runtime key** — tenant, API key, client IP — where the keys are
not known in advance and may be attacker-controlled. It creates one child
`RateController` or `ThroughputController` per active key, expires idle keys,
and caps how many keys can be live at once. Semantics:
[DynamicGroupController spec](../../utilities/dynamic-group-controller-draft.md).

## Quick start

```rust
use limitful::{ConfigError, DynamicGroupController, Error, GroupPolicy};
use std::time::Duration;

/// Build once at startup and share the handle (it is `Clone`). A controller
/// built per request would give every request its own empty budget.
pub fn tenant_limits() -> Result<DynamicGroupController<TenantId>, ConfigError> {
    // Each tenant: 8 in flight, 100 queued.
    DynamicGroupController::builder(|_tenant: &TenantId| GroupPolicy::rate(8).max_queued(100))
        .idle_time_to_live(Duration::from_secs(10 * 60)) // required: there is no "never expire"
        .max_active_groups(5_000) // required: the live-key cap
        .global_concurrency(200) // strongly recommended: per-tenant limits multiply
        .build()
}

pub async fn handle(
    tenants: &DynamicGroupController<TenantId>,
    tenant: TenantId,
    work: &Worker,
) -> Result<(), Error<WorkError>> {
    tenants.run(tenant, work.process()).await
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let tenants = tenant_limits()?;
    let work = Worker;
    // Two concurrent requests from tenant 42 share its 8 slots and its queue.
    let (a, b) = tokio::join!(
        handle(&tenants, TenantId(42), &work),
        handle(&tenants, TenantId(42), &work),
    );
    for done in [a, b] {
        if let Err(error) = done {
            eprintln!("tenant 42: {error}");
        }
    }
    Ok(())
}

// --- application types assumed by this example ---
/// An opaque tenant id from your authentication layer, never a secret.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u64);
impl std::fmt::Display for TenantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}
pub struct Worker;
#[derive(Debug, thiserror::Error)]
#[error("work failed")]
pub struct WorkError;
impl Worker {
    async fn process(&self) -> Result<(), WorkError> {
        todo!()
    }
}
```

Keys are your own identifiers, not secrets: a key's `Display` form appears in
events and synchronization scope names. Resolve an API key or session token to
an opaque account id first, and limit on that id.

## How it behaves

- `configure_group(&key)` returns the key's policy: `GroupPolicy::rate(concurrency)`
  (a `RateController` child, `concurrency` in flight) or
  `GroupPolicy::throughput(limit, per, strategy)` (a `ThroughputController`
  child, `limit` credits per `per`) ([D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)).
  It runs once per child creation, and again on every submission for a key
  that it refuses or whose policy is invalid; it must be pure, cheap,
  synchronous, and do no I/O. It also runs, creating nothing, when
  `can_start_now` or `estimated_start_at` asks about a key that has no group
  and could have one ([queries](#queries-and-snapshots)). It is not asked
  about a new key at the group limit or after `close`.
- `configure_group` is called with no lock held, so work for keys that have a
  group never waits for it. Other first submissions **for the same key** do
  wait: they block their thread, not only their task, until it returns, and
  then use the group it made. This is why it must be quick. If it panics, the
  panic reaches the caller that triggered it (`run(..).await`, or `spawn`
  itself, which submits at once), nothing is created or evicted, and the
  waiting submissions ask again. Callers that had joined a
  [shared call](./controller.md#coalesce-concurrent-identical-calls) for that
  submission get the panic too, as for a panic in the work.
- `configure_group` may use the controller for other keys, and that may create
  their groups. Work for a key that is still being configured is refused with
  `InvalidGroupConfiguration` instead of waiting for it. Inside it,
  `can_start_now` and `estimated_start_at` for a key with no group do not ask it,
  and answer `false` and `None`. Do not make it wait for another thread that uses
  the controller for the same key (a thread it starts and joins, say): that
  thread waits for the group, and neither ever returns.
- The two constructors return different builder types (`RateGroup`,
  `ThroughputGroup`). A closure whose arms return both needs a common type:
  annotate it `|key: &K| -> GroupPolicy` and end each arm with `.into()`, or
  build both policies up front with `.build()?` and return clones
  ([mixed policies](#mixed-policies-internal-tenants-by-concurrency-partners-by-rate)).
  It is the first compile error most people meet on this page.
- `idle_time_to_live` and `max_active_groups` are named and **required**:
  `build()` does not compile until both are set, in either order
  ([D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time)).
  The compile error names the missing one: "`idle_time_to_live` is required,
  and this builder has none yet".
- **Every child policy states its queue bound** with `.max_queued(n)`. There is
  no default: without it the policy does not convert into `GroupPolicy`, and
  neither `builder(..)` nor the policy's `build()` compiles
  ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)).
  The compile error says so: "a group policy must state `max_queued`, and this
  one has not yet".
  The bound is multiplied by `max_active_groups`: 5,000 tenants × 100 queued is
  up to 500,000 queued jobs.
- A refused or invalid key is still reported with its text: `JobRejected`
  carries `group: Some(..)` (the key's `Display` form) for `UnmatchedGroup`,
  `GroupCapacityReached`, and `InvalidGroupConfiguration` alike. The group
  limit is checked before `configure_group` is asked, so when every group is
  in use a new key gets `GroupCapacityReached`, a key the policy would refuse
  included.
- **A key evicts an idle group only once it has a usable policy.** When every
  slot is taken and an idle group could make room, `configure_group` is asked
  first. A key that it refuses, whose policy is invalid, or for which it
  panics evicts nobody, so unknown keys cannot clear out idle groups and the
  window and quota they remember. If the idle group gets work while
  `configure_group` runs, it stays, and the newcomer takes the next idle
  group or is refused with `GroupCapacityReached`.
- A job whose cancellation token has already fired ends as
  `Cancelled { stage: PreAdmission }` without creating a group. Other jobs
  that cannot run (a `cost` in a group limited by concurrency, a deadline
  that cannot be met) are refused by the group, which therefore exists first.
- **A key's policy is validated when its child is created**, on the first
  submission for that key (and again after an eviction), because `build()`
  cannot know runtime keys. An invalid policy — `concurrency` or `limit` of 0,
  a `graceful_shutdown_period` of zero — fails that submission with
  `Error::InvalidGroupConfiguration { group, reason }`, creates no child,
  consumes no group slot, and is retried on the key's next submission. To fail
  at startup instead, build each policy up front with
  `GroupPolicy::rate(..).max_queued(..).build()?` and let `configure_group` return clones (the
  plan-table recipe below does this).
- A group is live while anything is queued, running, **or waiting for queue
  room** in its child (`Overflow::Wait`). Only a group with none of those, idle
  for `idle_time_to_live`, is evictable.
- `tenants.group(key)` returns a handle that stores the key, not the child: it
  resolves the child on every call, so holding it never pins a group. After an
  eviction, the next call through the handle creates a fresh child (and may
  get `GroupCapacityReached`).
- `idle_time_to_live` and `max_active_groups` are required — there is no
  "never expire" ([D-121](../../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)).
- A group is evictable only when its child has nothing queued and nothing
  running. At `max_active_groups` with nothing evictable, the **newcomer** is
  rejected with `Error::GroupCapacityReached` — live work is never evicted
  ([D-122](../../decisions.md#d-122-eviction-never-discards-live-work),
  [D-123](../../decisions.md#d-123-at-capacity-refusal-is-distinct-from-queue-overflow)).
- Cancellation, timeouts, and queueing are entirely the child's; the owner
  adds no stage of its own.
- An evicted group forgets what it counted. A throughput child's window,
  tokens, and quota start again when the key returns, so keep
  `idle_time_to_live` longer than `per` and than a quota's period.
- A throughput group's quota is `Quota::Refill` or `Quota::Reset`.
  `Quota::Manual` is an invalid policy (`InvalidGroupConfiguration`, or a
  `ConfigError` from `.build()`): only `ThroughputController::adjust_quota`
  changes a manual quota, and a group has no such method, so the group would
  stop for good after its last credit
  ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)).
- `close` begins shutdown in every group. Once it has begun it runs to its
  end, and the `Closed` state is announced to listeners, also if the
  application drops every handle before the last job is done. A panic in a
  group's clock during `close` reaches the caller after every other group has
  been told; call `close` again for the one that was left out.
- When groups compete for `global_concurrency`, the next start goes to the group
  whose oldest waiting job was submitted first. `priority` orders the jobs within
  a group only: an urgent job takes its group's turn, it does not move the group
  ahead of others
  ([D-186](../../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)).
- A [shared call](./controller.md#coalesce-concurrent-identical-calls) made from
  `group(key).wrap(..)` belongs to that key. To share across keys, do not keep
  one `Coalesced` per key in a map, which grows with every key: share from one
  outer controller whose key names the tenant, and run the tenant's job inside
  it.
- Without `global_concurrency`, 5,000 tenants × 8 slots is 40,000 possible
  in-flight jobs, and a throughput child has no concurrency bound at all. The
  snapshot reports this exposure honestly.

## Recipes

### Per-tenant concurrency under a global ceiling, in axum

The tenant comes from your authentication middleware, never from a header the
client controls.

```rust
use axum::{
    Router,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use limitful::{DynamicGroupController, Error, GroupPolicy};
use std::{convert::Infallible, time::Duration};

pub fn with_tenant_limits(app: Router) -> Result<Router, limitful::ConfigError> {
    let tenants = DynamicGroupController::builder(|_tenant: &TenantId| {
        GroupPolicy::rate(8)
            .max_queued(50)
            .queue_wait_timeout(Duration::from_secs(2))
    })
    .idle_time_to_live(Duration::from_secs(600))
    .max_active_groups(10_000)
    .name("tenants")
    .global_concurrency(400)
    .build()?;
    // Add this layer *inside* your authentication layer, so the extension is set.
    Ok(app.layer(middleware::from_fn_with_state(tenants, limit_tenant)))
}

async fn limit_tenant(
    State(tenants): State<DynamicGroupController<TenantId>>,
    request: Request,
    next: Next,
) -> Response {
    let Some(tenant) = request.extensions().get::<TenantId>().copied() else {
        return StatusCode::UNAUTHORIZED.into_response(); // no authenticated tenant: refuse, never guess
    };
    match tenants
        .run(tenant, async move {
            Ok::<_, Infallible>(next.run(request).await)
        })
        .await
    {
        Ok(response) => response,
        Err(Error::GroupCapacityReached { .. }) => {
            (StatusCode::SERVICE_UNAVAILABLE, "too many active tenants").into_response()
        }
        Err(error) => (StatusCode::TOO_MANY_REQUESTS, error.to_string()).into_response(),
    }
}

// --- application types assumed by this example ---
/// Inserted into request extensions by your authentication middleware.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u64);
impl std::fmt::Display for TenantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}
```

### Per-account throughput from a cached plan table

API keys are secrets. Resolve each key to an opaque account id **before**
touching the controller, and key the plans, the groups, and any
synchronization scope on that id. The raw key never becomes a group, so it
never appears in an event, a log line, or Redis.

```rust
use limitful::{
    ConfigError, DynamicGroupController, Error, GroupPolicy, Start, ThroughputStrategy,
};
use std::{collections::HashMap, sync::Arc, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AccountId(pub u64);
impl std::fmt::Display for AccountId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "acct-{}", self.0)
    }
}

pub struct Plan {
    pub requests_per_second: u32,
    pub burst: u32,
}

pub fn accounts(
    plans: &HashMap<AccountId, Plan>,
) -> Result<DynamicGroupController<AccountId>, ConfigError> {
    // Validate every plan at startup; configure_group then only picks a prebuilt policy.
    let mut policies = HashMap::new();
    for (account, plan) in plans {
        let strategy = ThroughputStrategy::token_bucket(plan.burst, Start::Full);
        let policy =
            GroupPolicy::throughput(plan.requests_per_second, Duration::from_secs(1), strategy)
                .max_queued(100)
                .build()?;
        policies.insert(*account, policy);
    }
    let policies = Arc::new(policies);
    DynamicGroupController::builder(move |account: &AccountId| {
        policies
            .get(account)
            .cloned()
            .unwrap_or_else(GroupPolicy::reject)
    })
    .idle_time_to_live(Duration::from_secs(120))
    .max_active_groups(50_000)
    .global_concurrency(1_000)
    .build()
}

pub async fn serve(
    accounts: &DynamicGroupController<AccountId>,
    auth: &Auth,
    api_key: &str,
    search: &Search,
) -> Result<Hits, (u16, String)> {
    let Some(account) = auth.account_for(api_key) else {
        return Err((401, "unknown API key".into())); // never echo the key back
    };
    match accounts.run(account, search.query()).await {
        Ok(hits) => Ok(hits),
        Err(Error::UnmatchedGroup { .. }) => Err((403, format!("{account} has no plan"))),
        Err(Error::QueueFull) => Err((429, format!("{account} is over its rate"))),
        Err(error) => Err((503, error.to_string())),
    }
}

// --- application types assumed by this example ---
pub struct Auth;
impl Auth {
    /// Looks up a hash of the key in an in-memory table loaded at startup.
    fn account_for(&self, api_key: &str) -> Option<AccountId> {
        todo!()
    }
}
pub struct Search;
pub struct Hits;
#[derive(Debug, thiserror::Error)]
#[error("search failed")]
pub struct SearchError;
impl Search {
    async fn query(&self) -> Result<Hits, SearchError> {
        todo!()
    }
}
```

### Mixed policies: internal tenants by concurrency, partners by rate

```rust
use limitful::{ConfigError, DynamicGroupController, GroupPolicy, Overflow, ThroughputStrategy};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TenantId(pub String);

impl std::fmt::Display for TenantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

pub fn tenants() -> Result<DynamicGroupController<TenantId>, ConfigError> {
    DynamicGroupController::builder(|tenant: &TenantId| -> GroupPolicy {
        if tenant.0.starts_with("internal-") {
            GroupPolicy::rate(32)
                .max_queued(1_000)
                .overflow(Overflow::Wait { max_waiting: 200 })
                .into()
        } else {
            GroupPolicy::throughput(
                20,
                Duration::from_secs(1),
                ThroughputStrategy::SlidingWindow,
            )
            .max_queued(200)
            .into()
        }
    })
    .idle_time_to_live(Duration::from_secs(300))
    .max_active_groups(20_000)
    .global_concurrency(500)
    .build()
}
```

Keys must be `Clone + Eq + Hash + Display + Send + Sync + 'static`. `Display`
is used in events and synchronization scope names, so it must never contain a
secret: use an opaque id, as above.

### Static groups

For a fixed set of classes (plan tiers, endpoint families, traffic
priorities), key the controller by an enum. Rust v1 has no
`GroupedRateController`: this is its replacement, and an unknown class becomes
a compile error instead of a runtime `UnmatchedGroup` ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).

```rust
use limitful::{ConfigError, DynamicGroupController, Error, GroupPolicy};
use std::time::Duration;

/// A closed set of classes: an unknown class does not compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tier {
    Premium,
    Free,
}

/// The group's label in events and errors.
impl std::fmt::Display for Tier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Tier::Premium => "premium",
            Tier::Free => "free",
        })
    }
}

pub fn tier_limits() -> Result<DynamicGroupController<Tier>, ConfigError> {
    DynamicGroupController::builder(|tier: &Tier| match tier {
        Tier::Premium => GroupPolicy::rate(20).max_queued(500),
        Tier::Free => GroupPolicy::rate(4).max_queued(100),
    })
    // Required, but with one slot per variant no tier is ever evicted.
    .idle_time_to_live(Duration::from_secs(60 * 60))
    .max_active_groups(2) // one per variant: the key set is closed
    .global_concurrency(22) // optional: both tiers together
    .build()
}

pub async fn handle(
    tiers: &DynamicGroupController<Tier>,
    tier: Tier,
    api: &Api,
) -> Result<Reply, Error<ApiError>> {
    tiers.run(tier, api.handle()).await
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Reply;
#[derive(Debug, thiserror::Error)]
#[error("api error")]
pub struct ApiError;
impl Api {
    async fn handle(&self) -> Result<Reply, ApiError> {
        todo!()
    }
}
```

`max_active_groups` equal to the number of variants can never refuse a class,
and never evicts one either: a group is evicted only when a new key needs its
place, and here every key has a place of its own. With fewer slots than
variants, an idle class makes room for another and is created again, with the
same policy, on its next call; it had no queued or running work, so nothing
is lost.

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `configure_group` | `Fn(&K) -> impl Into<GroupPolicy>` (`builder` argument) | **required** | Per-key policy; runs on each child creation. Validated then: an invalid policy fails that submission with `InvalidGroupConfiguration` and uses no slot |
| `idle_time_to_live` | `Duration` | **required** (`build()` does not compile without it) | Idle time before a group may be evicted, by the owner's clock. Zero and `Duration::MAX` are refused. Measured from last submission or from becoming empty: `Undecided` ([open item](../../utilities/dynamic-group-controller-draft.md#open-items)); until it is decided, Rust v1 measures from becoming empty |
| `max_active_groups` | `usize` | **required** (`build()` does not compile without it), finite | Live-group cap; reaching it rejects newcomers. Zero and `usize::MAX` are refused |
| `global_concurrency` | `usize` | not set — strongly recommended; whether it becomes mandatory is `Undecided` | Shared ceiling across all children |
| `GroupPolicy::rate(concurrency)` | `usize` | — | `RateGroup`: `max_queued` (**required**, [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)), `overflow`, stage timeouts (`execution_timeout`: none unless set), `graceful_shutdown_period` (none unless set, [lifecycle](./controller.md#lifecycle-and-shutdown)), `clock`. `.build()` → `Result<GroupPolicy, ConfigError>` validates it now; `.into()` defers validation to child creation. Both need `max_queued` first |
| `GroupPolicy::throughput(limit, per, strategy)` | `u32, Duration, ThroughputStrategy` | — | `ThroughputGroup`: the above plus `pacing`, `minimum_start_spacing`, `quota` (`Quota::Refill` or `Quota::Reset`; `Quota::Manual` is refused, because nothing can adjust a group's quota) |
| Per-group scheduler (ADR-0012) | — | the group's `clock` | The scheduler seam is `Clock::sleep_until`; a group's `clock` overrides the owner's |
| Per-group priority scheduling (ADR-0012) | — | per job | `JobOptions::priority` on each call ([rule](./controller.md#per-call-options-joboptions)); a group policy has no priority settings |
| `GroupPolicy::reject()` | — | — | Refuse this key: `Error::UnmatchedGroup` |
| `clock` | `impl Clock` | `TokioClock` | Owner lifecycle clock and default for children |
| `name`, `on_event` | — | generated, none | Identity; listener from the first event. Each `on_event` call adds a listener, and all of them stay. Runs synchronously on the admission hot path, outside locks: keep it cheap and hand slow work to a channel ([delivery](./observability.md#delivery-guarantees)) |
| Eviction sweep | — | lazy, on access; no polling timer | A group is evicted only when a new key with a usable policy needs its slot: the group idle longest goes first, one per new key. Which groups go first is `Undecided` in the spec ([open item](../../utilities/dynamic-group-controller-draft.md#open-items)). At the limit the groups are looked at once per `idle_time_to_live` at most, not for every refused key, and never while holding up work for keys that have a group |

## Errors and outcomes

```rust
use limitful::{DynamicGroupController, Error};

pub async fn ingest(
    tenants: &DynamicGroupController<String>,
    tenant: String,
    events: &Ingest,
) -> Result<(), (u16, String)> {
    match tenants.run(tenant, events.write()).await {
        Ok(()) => Ok(()),
        Err(Error::GroupCapacityReached { max_active_groups }) => {
            Err((503, format!("tracking {max_active_groups} tenants already")))
        }
        Err(Error::UnmatchedGroup { group }) => Err((403, format!("unknown tenant {group}"))),
        Err(Error::InvalidGroupConfiguration { group, reason }) => {
            Err((500, format!("bad policy for {group}: {reason}")))
        } // a bug in configure_group
        Err(Error::QueueFull | Error::WaitingRoomFull) => {
            Err((429, "this tenant is over its limit".into()))
        }
        Err(Error::Task(error)) => Err((500, error.to_string())),
        Err(other) => Err((503, other.to_string())),
    }
}

// --- application types assumed by this example ---
pub struct Ingest;
#[derive(Debug, thiserror::Error)]
#[error("ingest failed")]
pub struct IngestError;
impl Ingest {
    async fn write(&self) -> Result<(), IngestError> {
        todo!()
    }
}
```

`GroupCapacityReached` ("we track too many tenants") is deliberately distinct
from `QueueFull` ("this tenant is overloaded") so operators can tell them
apart.

## Cancellation and deadlines

All stage behavior belongs to the selected child; see
[RateController](./rate-controller.md#cancellation-and-deadlines) and
[ThroughputController](./throughput-controller.md#cancellation-and-deadlines).

```rust
use limitful::{CancellationToken, DynamicGroupController, Error, JobOptions, StartDeadline};
use std::time::Duration;

pub async fn render(
    tenants: &DynamicGroupController<String>,
    tenant: String,
    pdf: &Pdf,
    gone: CancellationToken,
) -> Result<Vec<u8>, Error<PdfError>> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(1)))
        .cancellation(gone);
    tenants.run_with(tenant, options, pdf.render()).await
}

// --- application types assumed by this example ---
pub struct Pdf;
#[derive(Debug, thiserror::Error)]
#[error("pdf error")]
pub struct PdfError;
impl Pdf {
    async fn render(&self) -> Result<Vec<u8>, PdfError> {
        todo!()
    }
}
```

## Composition

```rust
use limitful::{DynamicGroupController, Error, Retry};
use std::time::Duration;

pub async fn webhook(
    tenants: &DynamicGroupController<String>,
    tenant: &str,
    hooks: &Hooks,
) -> Result<(), Error<HookError>> {
    // Retry outside the per-tenant child: each attempt re-enters that tenant's queue.
    Retry::with_backoff(|ctx| Duration::from_millis(200) * 2u32.pow(ctx.attempt.min(6)))
        .attempts(5)
        .run(|| tenants.run(tenant.to_owned(), hooks.deliver(tenant)))
        .await
}

// --- application types assumed by this example ---
pub struct Hooks;
#[derive(Debug, thiserror::Error)]
#[error("webhook delivery failed")]
pub struct HookError;
impl Hooks {
    async fn deliver(&self, tenant: &str) -> Result<(), HookError> {
        todo!()
    }
}
```

For a small, fixed set of classes, key the controller by an enum
([Static groups](#static-groups)). A dynamic
group handle (`tenants.group(key)`) implements `Controller`, so it can gate an
accumulator or a tower layer per tenant.

## Observability

```rust
use limitful::{AggregateExposure, ControllerEvent, DynamicGroupController};

pub fn watch_tenants(tenants: &DynamicGroupController<TenantId>) -> limitful::Subscription {
    tenants.subscribe(|event| match event {
        // Keys are opaque ids (never secrets), but unbounded: logs, not metric labels.
        ControllerEvent::GroupCreated { group, policy, .. } => {
            println!("{group} active ({policy:?})")
        }
        ControllerEvent::GroupEvicted {
            group, idle_for, ..
        } => println!("{group} evicted after {idle_for:?} idle"),
        ControllerEvent::GroupCapacityReached { active_groups, .. } => {
            metrics::counter!("tenants.refused").increment(1);
            eprintln!("refused a new tenant: {active_groups} active");
        }
        _ => {}
    })
}

pub fn exposure(tenants: &DynamicGroupController<TenantId>) -> String {
    let s = tenants.snapshot();
    let bound = match s.exposure {
        AggregateExposure::Bounded(n) => format!("bounded at {n}"),
        AggregateExposure::Computed(n) => format!("worst case {n}"),
        AggregateExposure::Unbounded => "unbounded: set global_concurrency".to_owned(),
        _ => "unknown".to_owned(),
    };
    format!(
        "{} active (peak {}), {} evicted, {} refused, in flight {}",
        s.active_groups, s.high_water_mark, s.evictions, s.refusals, bound
    )
}

// --- application types assumed by this example ---
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u64);
impl std::fmt::Display for TenantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}
```

### Queries and snapshots

`tenants.snapshot()` is a `DynamicSnapshot`: `state`, `active_groups`,
`rate_groups`, `throughput_groups`, `high_water_mark`, `evictions`, `refusals`
(jobs refused because every group was in use), `exposure` and
`listener_panics`. It holds counts, never keys.

`tenants.group(key).snapshot()` is a `GroupSnapshot`: `concurrency`,
`in_flight`, `queued`, `waiting_for_queue`, `listener_panics`. `concurrency`
is `Some(n)` for a group limited by concurrency, and `None` for a throughput
group and for a key that has no group now; the counts are then zero.
`listener_panics` counts the whole controller, not the group. Reading it
creates nothing.

`can_start_now` and `estimated_start_at` on a group handle answer for the
key's child. For a key with no group they answer what a new group would: they
ask `configure_group` for the key's policy, and say "now" only if a group
could be created (a free slot, or a group that is evictable), the policy is
valid, and the global ceiling has room. They create and evict nothing. From
inside `configure_group` they do not ask it, and answer `false` and `None`.

`GroupCapacityReached { active_groups }` carries the number of groups that
exist at the refusal. It is `max_active_groups`, or fewer while other groups
are being created, because each of those holds a place too.

Every event of a group names it in `group`: the job events, and for a
throughput group also `CreditsSpent` and `EligibilityDelayed`.

## Testing

```rust
use limitful::{DynamicGroupController, Error, GroupPolicy};
use std::{convert::Infallible, time::Duration};

#[tokio::test(start_paused = true)]
async fn a_busy_tenant_is_never_evicted_for_a_newcomer() -> anyhow::Result<()> {
    let tenants = DynamicGroupController::builder(|_: &String| GroupPolicy::rate(1).max_queued(10))
        .idle_time_to_live(Duration::from_secs(60))
        .max_active_groups(1)
        .build()?;

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let busy = tenants.group("acme".to_owned()).spawn(async move {
        started.send(()).ok(); // runs only once admitted: "acme" is now live
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await?; // a real barrier, not a scheduling guess

    let newcomer = tenants
        .run("globex".to_owned(), async { Ok::<_, Infallible>(()) })
        .await;
    assert!(matches!(
        newcomer,
        Err(Error::GroupCapacityReached {
            max_active_groups: 1
        })
    ));

    release.send(()).ok();
    busy.await?;
    tokio::time::sleep(Duration::from_secs(61)).await; // virtual: returns instantly; "acme" is now idle past its TTL
    tenants
        .run("globex".to_owned(), async { Ok::<_, Infallible>(()) })
        .await?; // "acme" is evicted to make room
    assert_eq!(tenants.snapshot().evictions, 1);
    Ok(())
}
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Policy shape | Union on `per: null \| Duration` | `RateGroupOptions` / `ThroughputGroupOptions` | `GroupPolicy::rate(..)` / `GroupPolicy::throughput(..)` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Routing | `groupBy(input)` | `GroupBy` | The caller passes the key | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Unknown keys | `unknownGroup: { type: "reject" }` | — | `GroupPolicy::reject()` | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Policy table | Array of `{ key, config }` | — | A `match` or a `HashMap` lookup in `configure_group` | [RS-003](./decisions.md#rs-003-how-does-work-receive-its-input) |
| Key type | `string` | generic | `K: Clone + Eq + Hash + Display + Send + Sync + 'static` | — |
| Invalid per-key policy | Rejected by the type checker | `InvalidGroupConfigurationError<TKey>` returned at child creation | `Error::InvalidGroupConfiguration` at child creation, or `.build()?` up front | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
