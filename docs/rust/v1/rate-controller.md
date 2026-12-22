# RateController

`RateController` keeps at most `N` jobs in flight and holds the rest in a
bounded queue. Use it for anything with a concurrency limit: database
connections, a vendor's "max 8 concurrent requests", CPU-heavy handlers.
Semantics: [RateController spec](../../utilities/rate-controller.md). Shared
surface: [controller.md](./controller.md).

## Quick start

```rust
use limitful::RateController;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let api_limit = RateController::builder(10).max_queued(1_000).build()?;
    let client = reqwest::Client::new();

    // The request is built inside the job, so nothing starts before admission.
    let response = api_limit
        .run(async { client.get("https://api.example.com/health").send().await })
        .await?;
    println!("{}", response.status());
    Ok(())
}
```

## How it behaves

- `concurrency` (`N`) is the hard in-flight ceiling. A job starts when a slot
  is free and every other gate agrees; otherwise it waits in the queue
  ([INV-4](../../architecture.md#invariants)).
- The queue is always bounded. When it is full, the default is to reject at
  once with `Error::QueueFull`; `Overflow::Wait` lets callers wait outside the
  queue in a bounded waiting room ([D-030](../../decisions.md#d-030-a-full-queue-rejects-immediately-by-default),
  [D-179](../../decisions.md#d-179-wait-mode-has-a-configurable-bounded-waiting-room)).
- A job that fails, panics, or times out never harms the controller or other
  callers: its slot is released and the next job starts (INV-12). Inline work
  still runs *in your task*, though: a panic unwinds through `run` like any
  panic, and every sibling future joined in that same task (`join_all`,
  `buffer_unordered`) is dropped with it. When one item's panic must not take
  its siblings down, give each item its own task with `spawn`; the panic is
  then resumed only where that `JobHandle` is awaited.
- It never retries ([D-004](../../decisions.md#d-004-ratecontroller-never-retries)) and never limits by time window
  ([D-001](../../decisions.md#d-001-ratecontroller-limits-by-concurrency-not-by-time-window)).
- `run` executes inline: no worker tasks exist. The portable worker-count
  sampler becomes `concurrency_sampler`, which sets an *effective*
  concurrency at or below `N` ([RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers)).
  An `adaptive` policy sets the same number, so a controller takes one or the
  other: configuring both is a `ConfigError::Invalid` at `build()`, never a
  silent precedence rule. Applying the initial value emits no
  `EffectiveConcurrencyChanged`; only later changes do.

## Recipes

### Share one database budget across a service

```rust
use limitful::{ConfigError, Error, RateController};
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    db: Arc<Db>,
    db_limit: RateController, // every clone shares the same 20 slots
}

impl AppState {
    pub fn new(db: Db) -> Result<Self, ConfigError> {
        let db_limit = RateController::builder(20)
            .name("postgres")
            .max_queued(2_000)
            .build()?;
        Ok(Self {
            db: Arc::new(db),
            db_limit,
        })
    }

    pub async fn order(&self, id: u64) -> Result<Order, Error<DbError>> {
        self.db_limit.run(self.db.order(id)).await
    }

    pub async fn refund(&self, id: u64, cents: u64) -> Result<(), Error<DbError>> {
        self.db_limit.run(self.db.refund(id, cents)).await
    }
}

// --- application types assumed by this example ---
pub struct Db;
pub struct Order;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn order(&self, id: u64) -> Result<Order, DbError> {
        todo!()
    }
    async fn refund(&self, id: u64, cents: u64) -> Result<(), DbError> {
        todo!()
    }
}
```

Twenty is the ceiling across `order` and `refund` together, not per method.

### Import a file without rejecting rows: bounded waiting

```rust
use futures::StreamExt;
use limitful::{Error, Overflow, RateController};
use std::time::Duration;

/// What happened to every row: the caller can retry exactly the rows that need it.
#[derive(Debug, Default)]
pub struct ImportReport {
    pub imported: usize,
    pub failed: Vec<(RowId, String)>, // the warehouse refused the row
    pub not_run: Vec<(RowId, String)>, // never started: timed out waiting, or the import was shut down
}

pub async fn import(rows: Vec<Row>, warehouse: &Warehouse) -> anyhow::Result<ImportReport> {
    let limit = RateController::builder(8)
        .max_queued(64)
        .overflow(Overflow::Wait { max_waiting: 256 }) // producers wait for queue room, bounded
        .pre_admission_timeout(Duration::from_secs(30)) // give up waiting for room after 30 s
        .build()?;

    let mut report = ImportReport::default();
    let mut results = futures::stream::iter(rows)
        .map(|row| {
            let id = row.id;
            let limit = &limit;
            async move { (id, limit.run(warehouse.upsert(row)).await) }
        })
        .buffer_unordered(256); // never more submissions than queue + waiting room
    // Collect every outcome; no early return, so no row silently disappears.
    while let Some((id, result)) = results.next().await {
        match result {
            Ok(()) => report.imported += 1,
            Err(Error::Task(error)) => report.failed.push((id, error.to_string())),
            Err(error) => report.not_run.push((id, error.to_string())),
        }
    }
    Ok(report)
}

// --- application types assumed by this example ---
#[derive(Debug, Clone, Copy)]
pub struct RowId(pub u64);
pub struct Row {
    pub id: RowId,
}
pub struct Warehouse;
#[derive(Debug, thiserror::Error)]
#[error("warehouse error")]
pub struct WarehouseError;
impl Warehouse {
    async fn upsert(&self, row: Row) -> Result<(), WarehouseError> {
        todo!()
    }
}
```

Returning early from that loop (with `?` or `bail!`) would drop
`buffer_unordered`, and with it every queued and running upsert: queued rows
are withdrawn and never run, running ones are no longer polled. That is a
valid fail-fast choice, but then report which ids were never attempted.

`Overflow::UnboundedWait` exists, but it gives up the memory bound and must be
a deliberate choice ([D-179](../../decisions.md#d-179-wait-mode-has-a-configurable-bounded-waiting-room)).

### Back off concurrency when replicas lag

> **`Probe` comes after v1** ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). The sampler ships in v1: until then,
> read the lag from a value your own task refreshes.

```rust
use limitful::{ConfigError, Probe, RateController};
use std::time::Duration;

pub fn reporting_limit(replica_lag: Probe<Duration>) -> Result<RateController, ConfigError> {
    RateController::builder(64) // the hard ceiling; the sampler can only go below it
        .max_queued(5_000)
        .concurrency_sampler(move |s| {
            // Only a fresh reading counts: missing or stale -> None -> hold (D-183).
            let snapshot = replica_lag.snapshot();
            let lag = *snapshot.fresh_value()?;
            Some(if lag > Duration::from_secs(5) {
                8
            } else {
                s.concurrency
            })
        })
        .sample_interval(Duration::from_secs(1))
        .max_scaling_delta(8) // move at most 8 per sample
        .build()
}
```

The sampler is synchronous and must not do I/O; the [`Probe`](./probe.md)
does the remote read. Returning `None` holds the current value
([D-183](../../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)),
which is why the sampler reads `fresh_value()`: `current()` keeps returning the
last value while the source is down, and a stale measurement must never steer
the count.

### One ceiling across every instance

> **v1.1.** Needs the synchronization provider and `limitful-redis` ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).

```rust
use limitful::{ConfigError, RateController};
use limitful_redis::RedisSynchronization;

pub fn vendor_limit(redis: &RedisSynchronization) -> Result<RateController, ConfigError> {
    RateController::builder(50) // 50 in flight across all instances sharing "vendor-api"
        .max_queued(1_000)
        .synchronization(redis.scope("vendor-api"))
        .build() // fails if the scope lacks the AtomicConcurrencyClaim capability (D-150)
}
```

See [redis-synchronization.md](./redis-synchronization.md) to create the
provider.

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `concurrency` | `usize` (`builder` argument) | **required** | The absolute in-flight **ceiling** `N`; `0` is a `ConfigError`. A sampler or adaptive policy can only lower the effective value, never exceed `N` ([ceiling or nominal](./adaptive-capacity-policy.md#ceiling-or-nominal-what-the-builder-number-means)) |
| `max_queued` | `usize` | 1,024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Queue capacity; `0` means no queue: start now or reject |
| `overflow` | `Overflow` | `Overflow::Reject` | `Reject`, `Wait { max_waiting }`, or `UnboundedWait` |
| `pre_admission_timeout` | `Duration` | not configured | Limit on waiting for queue room |
| `queue_wait_timeout` | `Duration` | not configured | Limit on time queued; expired jobs are removed |
| `execution_timeout` | `Duration` | none ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Drops the running work and reports `TimedOut { stage: Execution }` |
| `concurrency_sampler` | `Fn(&SampleContext) -> Option<usize>` | none (effective = `N`) | Effective concurrency, clamped to `1..=N`. One capacity seam per controller: setting it **and** `adaptive` makes `build()` return `ConfigError::Invalid` |
| `sample_interval` | `Duration` | 1 s ([D-174](../../decisions.md#d-174-parallelworkers-defaults-sampling-to-one-second)) | How often the sampler runs |
| `max_scaling_delta` | `usize` | 1 ([D-021](../../decisions.md#d-021-worker-count-changes-by-one-per-sample-by-default)) | Largest change per sample |
| `adaptive` (after v1) | `AdaptiveCapacityPolicy` | none (off, [D-142](../../decisions.md#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later)) | Proposes an effective concurrency ≤ `N`; its `maximum` must be ≤ `concurrency`. Not combinable with `concurrency_sampler` (`ConfigError::Invalid`) |
| `clock` | `impl Clock` | `TokioClock` | Time source for timeouts and sampling |
| `synchronization` (v1.1) | `SynchronizationScope` | none ([D-207](../../decisions.md#d-207-no-synchronization-by-default)) | Cross-instance ceiling |
| `name` | `impl Into<Arc<str>>` | generated | Controller identity in events |
| `on_event` | `Fn(&ControllerEvent)` | none | Listener from the first event. Runs synchronously on the admission hot path, outside locks: keep it cheap and hand slow work to a channel ([delivery](./observability.md#delivery-guarantees)) |
| `JobOptions::cost` | `u32` | unset | Any explicit cost — `0`, `1`, or more — is rejected with `InvalidJobOptions` ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)) |

## Errors and outcomes

```rust
use axum::http::StatusCode;
use limitful::{CancelStage, Error, RateController, TimeoutStage};

pub async fn thumbnail(
    limit: &RateController,
    images: &Images,
    id: &str,
) -> Result<Vec<u8>, StatusCode> {
    limit
        .run(images.render_thumbnail(id))
        .await
        .map_err(|error| match error {
            Error::Task(ImageError::NotFound) => StatusCode::NOT_FOUND,
            Error::Task(ImageError::Corrupt) => StatusCode::UNPROCESSABLE_ENTITY,
            Error::QueueFull | Error::WaitingRoomFull | Error::DeadlineUnreachable => {
                StatusCode::SERVICE_UNAVAILABLE
            }
            Error::TimedOut {
                stage: TimeoutStage::Execution,
            } => StatusCode::GATEWAY_TIMEOUT,
            Error::TimedOut { .. } => StatusCode::SERVICE_UNAVAILABLE, // pre-admission or queue-wait
            Error::Cancelled {
                stage: CancelStage::Executing,
            } => StatusCode::REQUEST_TIMEOUT,
            Error::Closed | Error::Cancelled { .. } => StatusCode::SERVICE_UNAVAILABLE,
            Error::InvalidJobOptions { .. } => StatusCode::INTERNAL_SERVER_ERROR, // a bug: e.g. cost on RateController
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        })
}

// --- application types assumed by this example ---
pub struct Images;
#[derive(Debug, thiserror::Error)]
pub enum ImageError {
    #[error("no such image")]
    NotFound,
    #[error("image is corrupt")]
    Corrupt,
}
impl Images {
    async fn render_thumbnail(&self, id: &str) -> Result<Vec<u8>, ImageError> {
        todo!()
    }
}
```

`RateController` never returns `UnmatchedGroup`, `GroupCapacityReached`, or
`RetryExhausted`; the wildcard arm covers them and future variants.

## Cancellation and deadlines

```rust
use limitful::{CancellationToken, Error, JobOptions, RateController, StartDeadline};
use std::time::Duration;

pub async fn export(
    limit: &RateController,
    exporter: &Exporter,
    account: u64,
    client_gone: CancellationToken,
) -> Result<Csv, Error<ExportError>> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(2)))
        .cancellation(client_gone);
    limit.run_with(options, exporter.export(account)).await
}

// --- application types assumed by this example ---
pub struct Exporter;
pub struct Csv;
#[derive(Debug, thiserror::Error)]
#[error("export failed")]
pub struct ExportError;
impl Exporter {
    async fn export(&self, account: u64) -> Result<Csv, ExportError> {
        todo!()
    }
}
```

- A `RateController` cannot know when a slot will free, so it rejects a
  deadline at submission (`DeadlineUnreachable`) only when the queue is
  provably too deep — for example when `max_queued` jobs are ahead and none
  can finish in time. Otherwise the job queues and an expired deadline
  removes it (`TimedOut { stage: QueueWait }`).
- The token removes queued work; running work finishes and the caller then
  gets `Cancelled { stage: Executing }` (D-182). Dropping the future instead
  stops polling it; effects it already started elsewhere may still complete. Both are on [controller.md](./controller.md#cancellation-and-deadlines),
  with the open decision in [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182).

## Composition

```rust
use limitful::{AsyncAccumulator, Batch, ConfigError, Error, RateController, Retry};
use std::time::Duration;

// Retry outside: each attempt takes its own slot; the 200 ms backoff holds none (INV-6).
pub async fn fetch_rates(limit: &RateController, fx: &Fx) -> Result<Rates, Error<FxError>> {
    Retry::attempts(3)
        .delay(Duration::from_millis(200))
        .run(|| limit.run(fx.latest()))
        .await
}

// Limit how many *batches* run at once: give the controller to the accumulator.
pub fn price_loader(
    limit: RateController,
    fx: Fx,
) -> Result<AsyncAccumulator<String, Rates, FxError>, ConfigError> {
    AsyncAccumulator::builder(move |pairs: Batch<String>| {
        let fx = fx.clone();
        async move { fx.many(&pairs).await }
    })
    .max_batch_size(50)
    .accumulation_interval(Duration::from_millis(10))
    .max_queued(5_000)
    .controller(limit) // each batch call is one RateController job
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Fx;
pub struct Rates;
#[derive(Debug, Clone, thiserror::Error)]
#[error("fx error")]
pub struct FxError;
impl Fx {
    async fn latest(&self) -> Result<Rates, FxError> {
        todo!()
    }
    async fn many(&self, pairs: &[String]) -> Result<Vec<Result<Rates, FxError>>, FxError> {
        todo!()
    }
}
```

Avoid the inverse — a retry *inside* `run` keeps one slot through every
attempt and backoff. Avoid one `RateController` per tenant: their ceilings sum;
use a [`DynamicGroupController`](./dynamic-group-controller.md) with a global
ceiling, keyed by an [enum](./dynamic-group-controller.md#static-groups) when
the classes are fixed. Never call `run` on the same controller from inside its own job: the
inner call can only wait for slots the outer call holds.

## Observability

```rust
use limitful::{ControllerEvent, JobOutcome, RateController};

pub fn instrument(limit: &RateController) -> limitful::Subscription {
    limit.subscribe(|event| match event {
        ControllerEvent::JobStarted { queued_for, .. } => {
            metrics::histogram!("db.queue_wait_seconds").record(queued_for.as_secs_f64());
        }
        ControllerEvent::JobFinished {
            outcome, duration, ..
        } => {
            let outcome = match outcome {
                JobOutcome::Succeeded => "ok",
                JobOutcome::Failed => "error",
                _ => "abandoned",
            };
            metrics::histogram!("db.job_seconds", "outcome" => outcome)
                .record(duration.as_secs_f64());
        }
        ControllerEvent::JobRejected { reason, .. } => {
            metrics::counter!("db.rejected", "reason" => format!("{reason:?}")).increment(1);
        }
        _ => {}
    })
}

pub fn health(limit: &RateController) -> serde_json::Value {
    let s = limit.snapshot();
    serde_json::json!({
        "in_flight": s.in_flight, "effective": s.effective_concurrency, "ceiling": s.concurrency,
        "queued": s.queued, "waiting_for_queue": s.waiting_for_queue, "rejected": s.totals.rejected,
    })
}
```

Rate-specific events: `EffectiveConcurrencyChanged` when the sampler or an
adaptive policy moves the effective ceiling. Full list:
[observability.md](./observability.md#controller-events).

## Testing

```rust
use limitful::{Error, JobOptions, RateController};
use std::{
    convert::Infallible,
    sync::Arc,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

#[tokio::test(start_paused = true)]
async fn never_more_than_two_in_flight() -> anyhow::Result<()> {
    let limit = RateController::builder(2).max_queued(10).build()?;
    let (current, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    // A job passes the barrier only while a second job is running too.
    let pair = Arc::new(tokio::sync::Barrier::new(2));

    let jobs = (0..6).map(|_| {
        let (current, peak, pair) = (current.clone(), peak.clone(), pair.clone());
        limit.run(async move {
            let now = current.fetch_add(1, Ordering::SeqCst) + 1;
            peak.fetch_max(now, Ordering::SeqCst);
            pair.wait().await;
            current.fetch_sub(1, Ordering::SeqCst);
            Ok::<_, Infallible>(())
        })
    });
    // Virtual time: if the limit were 1, the barrier would never open and this fails at once.
    let results =
        tokio::time::timeout(Duration::from_secs(5), futures::future::join_all(jobs)).await?;
    for result in results {
        result?;
    }
    assert_eq!(peak.load(Ordering::SeqCst), 2); // the observed peak, not a sample
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn full_queue_rejects_immediately() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(1).build()?;
    let (started, running_now) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let running = limit.spawn(async move {
        started.send(()).ok();
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running_now.await?; // the only slot is taken

    let mut queued = std::pin::pin!(limit.run(async { Ok::<_, Infallible>(()) }));
    assert!(futures::poll!(queued.as_mut()).is_pending()); // the first poll submitted it: it is queued

    let third = limit.run(async { Ok::<_, Infallible>(()) }).await;
    assert!(matches!(third, Err(Error::QueueFull)));

    release.send(()).ok();
    running.await?;
    queued.await?;
    Ok(())
}

#[tokio::test]
async fn any_explicit_cost_is_refused() -> anyhow::Result<()> {
    let limit = RateController::builder(4).max_queued(10).build()?;
    limit.run(async { Ok::<_, Infallible>(()) }).await?; // cost not set: accepted
    for cost in [0, 1, 3] {
        let refused = limit
            .run_with(JobOptions::new().cost(cost), async {
                Ok::<_, Infallible>(())
            })
            .await;
        assert!(
            matches!(refused, Err(Error::InvalidJobOptions { .. })),
            "cost {cost}"
        );
    }
    Ok(())
}
```

Paused tokio time and latches (`oneshot`, `Barrier`, an explicit
`futures::poll!`) make these deterministic: no test sleeps on wall time, and
none relies on `yield_now()` to order tasks. More in [testing.md](./testing.md).

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Create | `createRateController({ concurrency, maxQueued })` | `RateController.Create(fn, concurrency)` / `RateLimiter.Create` | `RateController::builder(concurrency).max_queued(n).build()?` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Call | `controller.wrap(fn)(input)` | `RunAsync(input, ct)` | `run(future)` | [RS-001](./decisions.md#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters) |
| Worker sampler | none | worker-count sampler | `concurrency_sampler` (effective concurrency) | [RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers) |
| `cost` | excluded from rate call options | `InvalidJobOptionsError` | `InvalidJobOptions` at submission | — |
| Execution timeout | Caller settled; slot held until settle | Token cancelled | Work future dropped (no further polls); slot freed | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| `max_queued` | Defaults to 1,024 | Defaults to 1,024 | Defaults to 1,024; required at `build()` until [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child) | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
