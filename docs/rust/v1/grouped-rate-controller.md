# GroupedRateController

A concurrency limit per **known** class of work — plan tiers, endpoint
families, traffic priorities — with an optional global ceiling across all of
them. Groups are fixed at build time
([D-060](../../decisions.md#d-060-groups-are-static)); for tenant ids, API keys,
or IPs discovered at runtime use
[`DynamicGroupController`](./dynamic-group-controller.md). Semantics:
[GroupedRateController spec](../../utilities/grouped-rate-controller.md).

## Quick start

```rust
use limitful::{ConfigError, Error, GroupLimits, GroupedRateController};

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

/// Build once at startup. Every request for a tier must meet the same queue,
/// so share this handle (it is `Clone`); never build it per request.
pub fn tier_limits() -> Result<GroupedRateController<Tier>, ConfigError> {
    GroupedRateController::builder()
        .group(Tier::Premium, GroupLimits::new(20).max_queued(500))
        .group(Tier::Free, GroupLimits::new(4).max_queued(100))
        .build()
}

pub async fn handle(
    groups: &GroupedRateController<Tier>,
    api: &Api,
    tier: Tier,
    request: &Request,
) -> Result<Reply, Error<ApiError>> {
    groups.run(tier, api.handle(request)).await
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let groups = tier_limits()?;
    let api = Api;
    let (first, second) = (
        Request {
            path: "/reports/1".into(),
        },
        Request {
            path: "/reports/2".into(),
        },
    );
    // Two concurrent free-tier requests share the Free group's 4 slots and queue.
    let (a, b) = tokio::join!(
        handle(&groups, &api, Tier::Free, &first),
        handle(&groups, &api, Tier::Free, &second),
    );
    for reply in [a, b] {
        match reply {
            Ok(reply) => println!("{}", reply.body),
            Err(error) => eprintln!("refused or failed: {error}"),
        }
    }
    Ok(())
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Request {
    pub path: String,
}
pub struct Reply {
    pub body: String,
}
#[derive(Debug, thiserror::Error)]
#[error("api error")]
pub struct ApiError;
impl Api {
    async fn handle(&self, request: &Request) -> Result<Reply, ApiError> {
        todo!()
    }
}
```

In a service, call `tier_limits()` once in `main` and keep the handle in your
application state (for axum, a field of the router's `State`).

## How it behaves

- The group key is any `Copy + Eq + Hash + Debug + Display + Send + Sync + 'static`
  type — normally a fieldless enum. `Display` is the group's label in events
  and errors (a stable name you choose; derived `Debug` output is not a
  contract). The `Send + Sync + 'static` part is what lets the controller, and
  every `group(key)` handle, be shared across tasks.
  You choose the group per call: `run(group, future)`
  ([RS-017](./decisions.md#rs-017-how-does-work-choose-a-group)).
- Each group's `concurrency` always applies. With `global_concurrency`, the sum
  across groups also stays at or below it, and when that ceiling is contended
  the globally longest-waiting eligible job goes next
  ([D-186](../../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)).
  Without it, total concurrency can reach the sum of the group limits.
- A key with no configured group goes to `default_group` if set, otherwise
  fails with `Error::UnmatchedGroup` ([D-061](../../decisions.md#d-061-unmatched-items-route-to-a-default-group-or-throw)).
- One scheduler with group indexes, not independent controllers: separate
  controllers could not provide global first-come-first-served contention.

## Recipes

### Plan tiers under one global ceiling

```rust
use limitful::{ConfigError, GroupLimits, GroupedRateController};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Plan {
    Enterprise,
    Team,
    Free,
}

/// The group's label in events and errors.
impl std::fmt::Display for Plan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Plan::Enterprise => "enterprise",
            Plan::Team => "team",
            Plan::Free => "free",
        })
    }
}

pub fn plan_limits() -> Result<GroupedRateController<Plan>, ConfigError> {
    GroupedRateController::builder()
        .name("api-plans")
        .group(Plan::Enterprise, GroupLimits::new(40).max_queued(2_000))
        .group(
            Plan::Team,
            GroupLimits::new(16)
                .max_queued(500)
                .queue_wait_timeout(Duration::from_secs(5)),
        )
        .group(
            Plan::Free,
            GroupLimits::new(4)
                .max_queued(50)
                .queue_wait_timeout(Duration::from_secs(1)),
        )
        .global_concurrency(48) // never more than 48 in flight in total, whatever the mix
        .build()
}
```

### Interactive and batch traffic with different timeouts

```rust
use limitful::{ConfigError, Error, GroupLimits, GroupedRateController};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Lane {
    Interactive,
    Batch,
}

/// The group's label in events and errors.
impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Lane::Interactive => "interactive",
            Lane::Batch => "batch",
        })
    }
}

pub fn lanes() -> Result<GroupedRateController<Lane>, ConfigError> {
    GroupedRateController::builder()
        .group(
            Lane::Interactive,
            GroupLimits::new(20)
                .max_queued(200)
                .queue_wait_timeout(Duration::from_secs(1))
                .execution_timeout(Duration::from_secs(5)),
        )
        .group(
            Lane::Batch,
            GroupLimits::new(5)
                .max_queued(2_000)
                .queue_wait_timeout(Duration::from_secs(60))
                .execution_timeout(Duration::from_secs(300)),
        )
        .global_concurrency(22)
        .build()
}

pub async fn query(
    lanes: &GroupedRateController<Lane>,
    db: &Db,
    sql: &str,
    from_ui: bool,
) -> Result<Rows, Error<DbError>> {
    let lane = if from_ui {
        Lane::Interactive
    } else {
        Lane::Batch
    };
    lanes.run(lane, db.query(sql)).await
}

// --- application types assumed by this example ---
pub struct Db;
pub struct Rows;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn query(&self, sql: &str) -> Result<Rows, DbError> {
        todo!()
    }
}
```

### Route unknown classes to a fallback group

```rust
use limitful::{ConfigError, Error, GroupLimits, GroupedRateController};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Endpoint {
    Search,
    Checkout,
    Admin, // deliberately has no limits of its own
    Other,
}

/// The group's label in events and errors.
impl std::fmt::Display for Endpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Endpoint::Search => "search",
            Endpoint::Checkout => "checkout",
            Endpoint::Admin => "admin",
            Endpoint::Other => "other",
        })
    }
}

pub fn endpoints() -> Result<GroupedRateController<Endpoint>, ConfigError> {
    GroupedRateController::builder()
        .group(Endpoint::Search, GroupLimits::new(30).max_queued(300))
        .group(Endpoint::Checkout, GroupLimits::new(10).max_queued(100))
        .group(Endpoint::Other, GroupLimits::new(2).max_queued(20))
        .default_group(Endpoint::Other) // Endpoint::Admin has no group: it shares Other's 2 slots
        .build()
}

pub fn classify(path: &str) -> Endpoint {
    match path {
        p if p.starts_with("/search") => Endpoint::Search,
        p if p.starts_with("/checkout") => Endpoint::Checkout,
        p if p.starts_with("/admin") => Endpoint::Admin, // routed to Other by default_group
        _ => Endpoint::Other,
    }
}

pub async fn serve(
    groups: &GroupedRateController<Endpoint>,
    backend: &Backend,
    path: &str,
) -> Result<String, Error<BackendError>> {
    groups.run(classify(path), backend.get(path)).await
}

// --- application types assumed by this example ---
pub struct Backend;
#[derive(Debug, thiserror::Error)]
#[error("backend error")]
pub struct BackendError;
impl Backend {
    async fn get(&self, path: &str) -> Result<String, BackendError> {
        todo!()
    }
}
```

### A group handle: wrap, shed, and pass to generic code

```rust
use limitful::{Error, GroupedRateController, JobOptions};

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

pub async fn free_tier_report(
    groups: &GroupedRateController<Tier>,
    reports: &Reports,
    user: u64,
) -> Result<Option<Report>, Error<ReportError>> {
    let free = groups.group(Tier::Free); // a cheap handle that implements `Controller`
    // Advisory: the answer may be stale by the time `call` submits, so the call
    // below can still queue or be rejected. It only sheds the obvious case cheaply.
    if !free.can_start_now(&JobOptions::new()) {
        return Ok(None); // shed: the free lane is saturated right now
    }
    let build = free
        .wrap(|user: u64| reports.build(user))
        .name("free-report");
    build.call(user).await.map(Some)
}

// --- application types assumed by this example ---
pub struct Reports;
pub struct Report;
#[derive(Debug, thiserror::Error)]
#[error("report error")]
pub struct ReportError;
impl Reports {
    async fn build(&self, user: u64) -> Result<Report, ReportError> {
        todo!()
    }
}
```

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `group(key, limits)` | `G`, `GroupLimits` | **at least one required** | A static group and its limits |
| `GroupLimits::new(concurrency)` | `usize` | **required per group** | The group's in-flight ceiling |
| `GroupLimits::max_queued` | `usize` | `Undecided` — **required per group at `build()`** | The group's queue capacity |
| `GroupLimits::overflow` | `Overflow` | `Reject` | Per group |
| `GroupLimits::{pre_admission, queue_wait, execution}_timeout` | `Duration` | not configured (`execution`: `Undecided`, none unless set) | Per-group stage timeouts |
| `default_group` | `G` | none: unmatched keys fail | Fallback group |
| `global_concurrency` | `usize` | not configured ([D-186](../../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)) | Shared ceiling across groups |
| `clock` | `impl Clock` | `TokioClock` | Time source |
| `synchronization` | `SynchronizationScope` | none | Group and global ceilings across instances |
| `name`, `on_event` | — | generated, none | Identity; listener from the first event. Runs synchronously on the admission hot path, outside locks: keep it cheap and hand slow work to a channel ([delivery](./observability.md#delivery-guarantees)) |
| Reserved shares | — | not offered ([D-132](../../decisions.md#d-132-reserved-group-shares-are-accepted-in-direction-and-deferred-in-scope)) | Deferred |
| Draining one group alone | — | not offered; `Undecided` ([open item](../../utilities/grouped-rate-controller.md#open-items)) | `close` applies to all groups; a `group(key)` handle has no `close` |

## Errors and outcomes

```rust
use limitful::{Error, GroupedRateController};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Region {
    Eu,
    Us,
    Apac,
}

/// The group's label in events and errors.
impl std::fmt::Display for Region {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Region::Eu => "eu",
            Region::Us => "us",
            Region::Apac => "apac",
        })
    }
}

pub async fn replicate(
    groups: &GroupedRateController<Region>,
    region: Region,
    store: &Store,
    key: &str,
) -> Result<(), String> {
    match groups.run(region, store.replicate(key)).await {
        Ok(()) => Ok(()),
        Err(Error::UnmatchedGroup { group }) => Err(format!("no limits configured for {group}")), // e.g. Apac, no default
        Err(Error::QueueFull) => Err(format!("{region:?} lane is full")),
        Err(Error::TimedOut { stage }) => Err(format!("{region:?} timed out during {stage:?}")),
        Err(Error::Task(error)) => Err(format!("replication failed: {error}")),
        Err(other) => Err(other.to_string()),
    }
}

// --- application types assumed by this example ---
pub struct Store;
#[derive(Debug, thiserror::Error)]
#[error("store error")]
pub struct StoreError;
impl Store {
    async fn replicate(&self, key: &str) -> Result<(), StoreError> {
        todo!()
    }
}
```

`QueueFull` refers to the group's own queue; groups never share queue
capacity.

## Cancellation and deadlines

Identical to [RateController](./rate-controller.md#cancellation-and-deadlines),
per group: a cancelled or expired job is removed from its group's queue and
never runs; a running job is never cancelled by `close(Shutdown::Drain)`.

```rust
use limitful::{CancellationToken, Error, GroupedRateController, JobOptions, StartDeadline};
use std::time::Duration;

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

pub async fn ask(
    groups: &GroupedRateController<Tier>,
    tier: Tier,
    model: &Model,
    prompt: &str,
    gone: CancellationToken,
) -> Result<String, Error<ModelError>> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(3)))
        .cancellation(gone);
    groups.run_with(tier, options, model.answer(prompt)).await
}

// --- application types assumed by this example ---
pub struct Model;
#[derive(Debug, thiserror::Error)]
#[error("model error")]
pub struct ModelError;
impl Model {
    async fn answer(&self, prompt: &str) -> Result<String, ModelError> {
        todo!()
    }
}
```

## Composition

```rust
use limitful::{Error, GroupedRateController, Retry};
use std::time::Duration;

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

pub async fn fetch(
    groups: &GroupedRateController<Tier>,
    tier: Tier,
    cdn: &Cdn,
    path: &str,
) -> Result<Vec<u8>, Error<CdnError>> {
    // Each attempt re-enters the tier's queue; backoff holds no group or global slot.
    Retry::attempts(3)
        .delay(Duration::from_millis(100))
        .run(|| groups.run(tier, cdn.get(path)))
        .await
}

// --- application types assumed by this example ---
pub struct Cdn;
#[derive(Debug, thiserror::Error)]
#[error("cdn error")]
pub struct CdnError;
impl Cdn {
    async fn get(&self, path: &str) -> Result<Vec<u8>, CdnError> {
        todo!()
    }
}
```

Per-tier batching is one [`AsyncAccumulator`](./async-accumulator.md) per tier
whose `controller` is `groups.group(tier)`. Routing is your own `match` at the
call site, so there is nothing to configure for it.

## Observability

```rust
use limitful::{ControllerEvent, GroupedRateController};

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

pub fn dashboard(groups: &GroupedRateController<Tier>) {
    let s = groups.snapshot();
    println!(
        "total {} in flight (global ceiling {:?})",
        s.in_flight, s.global_concurrency
    );
    for (tier, g) in &s.groups {
        println!(
            "{tier:?}: {}/{} in flight, {} queued",
            g.in_flight, g.concurrency, g.queued
        );
    }
}

pub fn count_rejections(groups: &GroupedRateController<Tier>) -> limitful::Subscription {
    groups.subscribe(|event| {
        if let ControllerEvent::JobRejected { group: Some(group), reason, .. } = event {
            // `group` is the key's Display form; static groups are a bounded set, so it
            // is a safe metric label.
            metrics::counter!("api.rejected", "tier" => group.to_string(), "reason" => format!("{reason:?}")).increment(1);
        }
    })
}
```

Events carry `group: Some(..)`, an `Arc<str>` holding the key's `Display` form — a
stable label you control, unlike `Debug` output. `Error::UnmatchedGroup { group }`
uses the same text.

## Testing

```rust
use limitful::{GroupLimits, GroupedRateController};
use std::{convert::Infallible, time::Duration};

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

#[tokio::test(start_paused = true)]
async fn a_full_free_lane_does_not_block_premium() -> anyhow::Result<()> {
    let groups = GroupedRateController::builder()
        .group(Tier::Premium, GroupLimits::new(2).max_queued(10))
        .group(Tier::Free, GroupLimits::new(1).max_queued(10))
        .build()?;

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let free_busy = groups.group(Tier::Free).spawn(async move {
        started.send(()).ok(); // runs only once admitted: the Free slot is now taken
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await?; // a real barrier, not a scheduling guess

    // Premium still starts immediately while Free is saturated. If it were blocked,
    // the virtual 1 s timeout fires instead of the test hanging.
    let premium = groups.run(Tier::Premium, async { Ok::<_, Infallible>(()) });
    tokio::time::timeout(Duration::from_secs(1), premium).await??;
    let snapshot = groups.snapshot();
    let free = snapshot
        .groups
        .iter()
        .find(|(tier, _)| *tier == Tier::Free)
        .map(|(_, g)| g.in_flight);
    assert_eq!(free, Some(1));

    release.send(()).ok();
    free_busy.await?;
    Ok(())
}
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Group set | Typed record of names | Enum + options | Enum key + `group(key, GroupLimits)` | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Routing | `groupBy(input)` | `GroupBy` selector | The caller passes the group | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Fallback | `unmatched: { type: "use-group" }` | default group | `default_group(G)` | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Per-group queries | `canStartNowFor(group)` (D-219) | per group | `group(key).can_start_now(..)` | [RS-018](./decisions.md#rs-018-is-the-shared-controller-contract-a-rust-trait) |
| Global ceiling | `globalConcurrency` | `GlobalConcurrency` | `global_concurrency` | — |
