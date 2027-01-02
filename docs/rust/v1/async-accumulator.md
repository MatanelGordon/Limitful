# AsyncAccumulator

Many callers each submit one item and await **their own** result; the
accumulator turns those items into one bulk call per batch. It is the
DataLoader pattern with a bounded queue, timeouts, and correct shutdown. To
close batches on a weight budget (tokens, bytes, rows), add
[`weigh_by`](./weighted-async-accumulator.md) to the same builder.
Semantics: [AsyncAccumulator spec](../../utilities/async-accumulator.md).

## Quick start

```rust
use limitful::{AsyncAccumulator, Batch, Error};
use std::time::Duration;

pub async fn handler(
    users: &AsyncAccumulator<u64, User, DbError>,
    id: u64,
) -> Result<User, Error<DbError>> {
    users.submit(id).await // concurrent callers within 5 ms share one query
}

pub fn user_loader(db: Db) -> Result<AsyncAccumulator<u64, User, DbError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |ids: Batch<u64>| {
        let db = db.clone();
        async move { db.users_by_id(&ids).await } // one result per id, in the same order
    })
    .max_batch_size(100)
    .accumulation_interval(Duration::from_millis(5))
    .max_queued(10_000)
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
pub struct User;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError; // need not be Clone: a whole-batch failure is shared through an Arc
impl Db {
    async fn users_by_id(&self, ids: &[u64]) -> Result<Vec<Result<User, DbError>>, DbError> {
        todo!()
    }
}
```

## How it behaves

- The batch function runs **once per batch** with every item in it
  ([D-040](../../decisions.md#d-040-asyncaccumulator-invokes-one-true-batch-function-per-batch)).
  It returns `Ok(Vec<Result<T, E>>)` — one outcome per item — or `Err(E)` for
  the whole batch.
- **Two failures, two variants.** A per-item `Err(e)` reaches that item's
  caller as `Error::Task(e)`. A whole-batch `Err(e)` reaches **every** caller in
  the batch as `Error::BatchFailed { batch_id, error }`, where `error` is one
  `Arc<E>` they all share. So a caller can tell "my item failed" from "the
  batch failed", and `E` never needs to be `Clone`: `tokio_postgres::Error`,
  `reqwest::Error`, or `sqlx::Error` work as they are.
- A batch closes on size, the accumulation window, a manual `flush`, or
  shutdown ([D-131](../../decisions.md#d-131-batches-flush-on-size-weight-interval-manual-request-or-shutdown)).
  The window starts when the first item arrives after idle, so a lone item is
  never held waiting to fill a batch ([D-047](../../decisions.md#d-047-the-accumulation-window-starts-when-the-first-item-arrives-after-idle)).
  While a backlog remains, batches start back to back: items that were queued
  while every batching slot was busy start as soon as a slot is free, as a
  partial batch too, without a window of their own
  ([D-046](../../decisions.md#d-046-batching-runs-on-parallelworkers-with-no-fixed-cadence)).
  Their `BatchStarted` event carries `BatchReason::Backlog`. Items that arrive
  beside a free slot wait for their window as usual.
- With `Overflow::Wait` or `UnboundedWait`, waiting callers enter the queue in
  arrival order, in the same step that makes room: a batch leaves, or an item is
  cancelled, dropped or times out
  ([D-179](../../decisions.md#d-179-wait-mode-has-a-configurable-bounded-waiting-room)).
  One that was waiting while every batching slot was busy is part of the
  backlog. An item's accumulation window counts from the moment it is handed
  over, also when it has to wait for room first: after a whole window it goes
  with the next free slot. So every waiting caller keeps its own window, and a
  caller that is polled is served although the ones ahead of it are not.
- Outcomes are positional by default: the `Vec` must have exactly one result
  per item, in order; anything else fails the batch with
  `Error::ContractViolation` ([D-181](../../decisions.md#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default)).
- `submit` is lazy, like `run`: the item is handed over — and `QueueFull`
  decided — on the first poll of the returned `Submit` future. The queue is
  bounded; a full queue rejects with `QueueFull` unless `Overflow::Wait` is set.
- No task runs until the first `submit`, which must happen inside a tokio
  runtime with a time driver (`enable_time`); outside one the submission is
  refused with `InvalidJobOptions`. Batches then run on tokio tasks the
  accumulator owns. That is why
  the batch closure is `Fn(Batch<I>) -> Fut + Send + Sync + 'static` with
  `Fut: Send + 'static`, `I` and `T` are `Send + 'static`, and `E` is
  `Send + Sync + 'static` (it may be shared by several callers' tasks).
- **Each `Submit` keeps its own item's time**, on the runtime that polls it:
  the accumulation window, the stage timeouts, the start deadline and the
  timeouts of its batch. The accumulator has no timer task. Await the future,
  spawn it, or hold it in `join_all`, a `JoinSet` or `select!`: anything that
  polls it when it asks. A `Submit` that is polled once and then left alone
  keeps no time; nothing is lost, and it is caught up by the next poll of any
  caller, or by its own.
- **Several runtimes.** Handles to one accumulator may be used from several
  tokio runtimes. A batch runs as one task, on a runtime that is being driven
  when the batch becomes due (the runtime of the caller whose poll ended the
  window, or of the batch that just finished), or else on the runtime of its
  first item.
  - An item that is only queued is not lost when its runtime shuts down: its
    batch runs on the runtime of another caller, and a batch task that has not
    called the batch function yet moves there too. Only when a batch is due
    and no runtime of any of its callers is left do those callers get
    `Cancelled { stage: Queued }`.
  - A batch whose function was running when its runtime shut down cannot be
    resumed: its callers get `Cancelled { stage: Executing }`, and with
    `compensate` configured a `CompensationFailed` event says the compensation
    could not run.
  - A runtime that is alive but not driven (a `current_thread` runtime between
    two `block_on` calls) runs nothing. A batch placed there keeps its
    batching slot until that runtime runs again. Callers on other runtimes
    still get their own timeouts on time, and their windows still end on time.
- The handle is a cheap `Clone + Send + Sync` value. Cloning it shares the
  same queue and never requires `I: Clone` or `T: Clone`.

For a *single* producer with no per-caller result, batch the stream itself
with tokio-stream's [`StreamExt::chunks_timeout`](https://docs.rs/tokio-stream/0.1/tokio_stream/trait.StreamExt.html#method.chunks_timeout)
(it is not a `futures::StreamExt` method). Use this accumulator for many
independent callers ([RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators)).

## Recipes

### Bulk inserts from many producers, with a clean shutdown

```rust
use futures::StreamExt;
use limitful::{AsyncAccumulator, Batch, CancellationToken, RateController, Shutdown};
use std::time::Duration;
use tokio::{sync::mpsc, task::JoinSet};
use tokio_stream::wrappers::ReceiverStream;

pub fn audit_inserts(
    pg: Pg,
    db_limit: RateController,
) -> Result<AsyncAccumulator<AuditEvent, (), PgError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |events: Batch<AuditEvent>| {
        let pg = pg.clone();
        async move {
            let count = events.len();
            pg.copy_in("audit_events", events.into_vec()).await?; // one COPY per batch
            Ok((0..count).map(|_| Ok(())).collect()) // one Ok per row; E need not be Clone
        }
    })
    .name("audit-inserts")
    .max_batch_size(500)
    .accumulation_interval(Duration::from_millis(50))
    .max_queued(50_000)
    .max_concurrent_batches(2)
    .controller(db_limit) // takes this handle; closing the accumulator never closes the controller
    .build()
}

#[derive(Debug, Default)]
pub struct IngestReport {
    pub written: u64,
    pub failed: u64,
    pub producer_panics: u64,
}

pub async fn ingest(
    sources: Vec<mpsc::Receiver<AuditEvent>>,
    pg: Pg,
    stop: CancellationToken,
) -> anyhow::Result<IngestReport> {
    let db_limit = RateController::builder(10).max_queued(1_000).build()?;
    let inserts = audit_inserts(pg, db_limit.clone())?; // a clone: this function still closes `db_limit`

    let mut producers = JoinSet::new();
    for source in sources {
        let (inserts, stop) = (inserts.clone(), stop.clone()); // one cheap handle clone per producer
        producers.spawn(async move {
            ReceiverStream::new(source)
                .take_until(stop.cancelled_owned()) // 1. stop intake when asked
                .map(|event| inserts.submit(event))
                .buffer_unordered(500) // up to 500 rows in flight per producer, so batches can fill
                .fold(IngestReport::default(), |mut report, outcome| async move {
                    match outcome {
                        Ok(()) => report.written += 1,
                        Err(error) => {
                            report.failed += 1; // counted, never `?`: one bad row must not abandon the rest
                            eprintln!("audit event not written: {error}");
                        }
                    }
                    report
                })
                .await
        });
    }

    // 2. Join every producer, even after one panics, so the shutdown below always runs.
    let mut total = IngestReport::default();
    while let Some(joined) = producers.join_next().await {
        match joined {
            Ok(report) => {
                total.written += report.written;
                total.failed += report.failed;
            }
            Err(_) => total.producer_panics += 1,
        }
    }
    // 3. Flush the last partial batch and wait for every batch to finish.
    inserts.close(Shutdown::Drain);
    inserts.closed().await;
    // 4. Only then close the database budget the accumulator was using.
    db_limit.close(Shutdown::Drain);
    db_limit.closed().await;
    Ok(total)
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Pg;
pub struct AuditEvent;
#[derive(Debug, thiserror::Error)]
#[error("postgres error")]
pub struct PgError;
impl Pg {
    async fn copy_in(&self, table: &str, rows: Vec<AuditEvent>) -> Result<(), PgError> {
        todo!()
    }
}
```

The order matters: stop intake, join producers without an early `?`, drain
the accumulator, then close what it depended on. Closing the controller first
would fail the final batches with `Closed`.

### Unordered backend results: keyed correlation

```rust
use limitful::{AsyncAccumulator, Batch, Correlation};
use std::time::Duration;

#[derive(Clone)]
pub struct Product {
    pub sku: String,
    pub price_cents: u64,
}

pub fn catalog(
    search: Search,
) -> Result<AsyncAccumulator<String, Product, SearchError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |skus: Batch<String>| {
        let search = search.clone();
        async move { search.products(&skus).await } // returns products in any order, some missing
    })
    .max_batch_size(200)
    .accumulation_interval(Duration::from_millis(10))
    .max_queued(20_000)
    .correlation(Correlation::keyed(
        |sku: &String| sku.clone(),
        |result: &Result<Product, SearchError>| match result {
            Ok(product) => product.sku.clone(),
            Err(SearchError::NotFound(sku)) => sku.clone(),
            Err(SearchError::Unavailable) => String::new(), // matches no caller: a contract violation
        },
    ))
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Search;
#[derive(Debug, thiserror::Error)]
pub enum SearchError {
    #[error("{0} not found")]
    NotFound(String),
    #[error("search unavailable")]
    Unavailable,
}
impl Search {
    async fn products(
        &self,
        skus: &[String],
    ) -> Result<Vec<Result<Product, SearchError>>, SearchError> {
        todo!()
    }
}
```

A missing key fails the whole batch: every caller in it receives
`Error::ContractViolation`
([D-181](../../decisions.md#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default)).
Duplicate and unknown returned keys are an
[open item](../../utilities/async-accumulator.md#open-items) in the shared
design. Until it is decided, this binding matches inputs with equal keys to
the results with that key one to one, in returned order, and treats a result
that matches no input as a contract violation for the whole batch.

### Share a database budget between batches and ordinary queries

```rust
use limitful::{AsyncAccumulator, Batch, ConfigError, Error, RateController, Shutdown};
use std::time::Duration;

pub struct Orders {
    db: Db,
    db_limit: RateController, // the pool's 20 connections, shared by batches and single queries
    by_id: AsyncAccumulator<u64, Order, DbError>,
}

impl Orders {
    pub fn new(db: Db) -> Result<Self, ConfigError> {
        let db_limit = RateController::builder(20).max_queued(2_000).build()?;
        let batch_db = db.clone();
        let by_id = AsyncAccumulator::builder(move |ids: Batch<u64>| {
            let db = batch_db.clone();
            async move { db.orders(&ids).await } // DbError is not Clone, and need not be
        })
        .max_batch_size(100)
        .accumulation_interval(Duration::from_millis(5))
        .max_queued(10_000)
        .max_concurrent_batches(4)
        .controller(db_limit.clone()) // each batch call is one job in the same 20-slot budget
        .build()?;
        Ok(Self {
            db,
            db_limit,
            by_id,
        })
    }

    pub async fn order(&self, id: u64) -> Result<Order, Error<DbError>> {
        // A failed batch arrives as Error::BatchFailed { error: Arc<DbError>, .. }.
        self.by_id.submit(id).await
    }

    pub async fn open_count(&self) -> Result<u64, Error<DbError>> {
        self.db_limit.run(self.db.count_open()).await // an ordinary query competes for the same slots
    }

    pub async fn shutdown(&self) {
        self.by_id.close(Shutdown::Drain);
        self.by_id.closed().await;
        self.db_limit.close(Shutdown::Drain); // the accumulator does not own the controller's shutdown
        self.db_limit.closed().await;
    }
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
pub struct Order;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn orders(&self, ids: &[u64]) -> Result<Vec<Result<Order, DbError>>, DbError> {
        todo!()
    }
    async fn count_open(&self) -> Result<u64, DbError> {
        todo!()
    }
}
```

`.controller(handle)` **moves** that handle into the accumulator; pass
`db_limit.clone()` to keep using the same budget elsewhere. The accumulator
uses the controller but never closes it, so close it yourself after the
accumulator has drained. Do not combine `.controller(..)` with a retry inside
the batch function ([Composition](#composition)).

The controller sees how each batch call ended: a batch function that returns
`Err` is a failed job of the controller, and one that panics a panicked job. A
per-item `Err` in an `Ok` batch is not a failure of the call.

A batch is formed when the controller admits it, and one batch asks the
controller at a time. While the controller makes
a batch wait, its items are still queued: they count toward `max_queued`, and
a token, a deadline, `queue_wait_timeout` or a dropped `Submit` still removes
them. Two things follow from the controller being yours to close:

- If the controller **refuses** a batch (it is closed, its queue is full, or
  its own timeout or cancellation ends the wait), the items that batch would
  have held fail with the controller's refusal, for example `Error::Closed`.
  The batch function is not called. This includes a controller that is only
  busy: its `QueueFull` or `WaitingRoomFull` reaches items that the
  accumulator had accepted, also during a drain. Give a shared controller a
  queue (or `Overflow::Wait`) that has room for one waiting batch next to its
  other work. The refusal does not fail items in no due batch. Every batch that is already due still asks in turn, so
  while the controller goes on refusing, each full batch in a long queue fails
  too, as does what a `flush` or a drain covers. A refusal also ends a
  backlog, and gives everything still queued or waiting one fresh accumulation
  window before it is asked for again, so that one busy moment of the
  controller does not run through the waiting room. A controller that still
  refuses when that window ends fails them; one that has admitted a batch since
  the last refusal gives the room a fresh window again. A panic in a function
  behind the controller does the same.
- When every queued item leaves while its batch waits for the controller, the
  wait is withdrawn: no credit is spent, and a drain does not wait for it. The
  controller reports it as a job that was cancelled while queued
  (`JobFinished` with `Cancelled`).
- If the controller **stops a running batch** (its `execution_timeout`, or
  `close(Shutdown::CancelPending)` on the controller), the controller drops
  the batch future. Every caller still waiting gets the controller's error
  (`TimedOut { stage: Execution }` or `Cancelled { stage: Executing }`), and
  `compensate` receives those items with `ItemOutcome::NoResult`.

Nothing is lost silently in either case. To avoid both, close the accumulator
first and the controller after `closed()` resolves.

### End of input: flush the partial batch now

```rust
use limitful::{AsyncAccumulator, Batch, Error};
use std::time::Duration;

pub fn row_writer(db: Db) -> Result<AsyncAccumulator<Row, RowId, DbError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |rows: Batch<Row>| {
        let db = db.clone();
        async move { db.insert_rows(rows.into_vec()).await }
    })
    .max_batch_size(200)
    .accumulation_interval(Duration::from_millis(250))
    .max_queued(20_000)
    .build()
}

/// One uploaded CSV. Its rows share batches with other uploads; at the end of the file
/// `flush` sends the last partial batch now instead of after the 250 ms window.
pub async fn import_csv(
    writer: &AsyncAccumulator<Row, RowId, DbError>,
    rows: Vec<Row>,
) -> Vec<Result<RowId, Error<DbError>>> {
    let submitted = futures::future::join_all(rows.into_iter().map(|row| writer.submit(row)));
    // `join` polls `submitted` first, so every row is handed over before `flush` closes the batch.
    let (results, ()) = futures::future::join(submitted, writer.flush()).await;
    results
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
pub struct Row;
pub struct RowId;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn insert_rows(&self, rows: Vec<Row>) -> Result<Vec<Result<RowId, DbError>>, DbError> {
        todo!()
    }
}
```

`flush` is `async fn flush(&self)`. It closes the accumulating batch now —
and as many full batches as the bounds need — and resolves once those batches
have finished, so it works as a barrier (D-131). It covers callers that still
wait for queue room, and a batch that already runs with items handed over
before the flush is waited for too, also during a drain. It never fails: on an empty
or closed accumulator it returns at once, and concurrent flushes coalesce into
one boundary. It does **not** stop intake; `close(Shutdown::Drain)` is the
final flush that also refuses new items.

### Undo work for callers who gave up: compensation

```rust
use limitful::{
    AsyncAccumulator, Batch,
    accumulator::{Compensation, ItemOutcome},
};
use std::time::Duration;

pub fn reservations(
    inventory: Inventory,
) -> Result<AsyncAccumulator<Hold, HoldId, InvError>, limitful::ConfigError> {
    let undo = inventory.clone();
    AsyncAccumulator::builder(move |holds: Batch<Hold>| {
        let inventory = inventory.clone();
        async move { inventory.reserve_many(holds.into_vec()).await }
    })
    .max_batch_size(50)
    .accumulation_interval(Duration::from_millis(20))
    .max_queued(5_000)
    .item_execution_timeout(Duration::from_secs(2)) // a caller stops waiting; the batch continues
    .compensate(move |comp: Compensation<Hold, HoldId, InvError>| {
        let undo = undo.clone();
        async move {
            // Only affected items are here: holds that reached their caller are never released.
            for affected in comp.affected {
                match affected.outcome {
                    ItemOutcome::Completed(Ok(hold)) => undo.release(hold).await?,
                    ItemOutcome::Completed(Err(_)) => {} // nothing was reserved for this item
                    // No per-item answer: the hold may or may not exist, so undo by request id.
                    _ => undo.release_request(&affected.input.request_id).await?,
                }
            }
            Ok(())
        }
    })
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Inventory;
#[derive(Clone)]
pub struct Hold {
    pub request_id: String,
    pub sku: String,
    pub quantity: u32,
}
pub struct HoldId(pub u64);
#[derive(Debug, thiserror::Error)]
#[error("inventory error")]
pub struct InvError;
impl Inventory {
    async fn reserve_many(
        &self,
        holds: Vec<Hold>,
    ) -> Result<Vec<Result<HoldId, InvError>>, InvError> {
        todo!()
    }
    async fn release(&self, hold: HoldId) -> Result<(), InvError> {
        todo!()
    }
    async fn release_request(&self, request_id: &str) -> Result<(), InvError> {
        todo!()
    }
}
```

- The callback receives an owned `Compensation<I, T, E>` holding **only the
  affected items**: callers that timed out or cancelled after their batch
  started, or every item of a batch that timed out or was cancelled with the
  instance (`comp.reason` says which). Callers who received their result never
  appear.
- A result counts as received when its `Submit` future returned it. If the
  result had arrived and the future is dropped before it is polled again (an
  aborted task, or a `select!` that took another branch), nobody read it:
  `compensate` is called for that item alone, with `CallersGaveUp`. So one
  batch is named by one call for the callers that had left when it ended, and
  by one more call for each result that was left unread afterwards.
- A compensation call is a task on a tokio runtime. If that runtime shuts down
  before the call has finished, or a batch is lost with its runtime while its
  function ran, `CompensationFailed` says that the compensation was lost.
- Each `Affected` carries the item's `job_id`, its `input`, and an
  `ItemOutcome`: `Completed(result)` when the batch returned a result for it,
  `BatchFailed(error)` — the same `Arc<E>` its caller received — when the whole
  batch failed, `NoResult` when the batch returned none for it.
- The batch function consumes its inputs (`into_vec()` moves them), so
  `compensate` requires `I: Clone`: only when a compensation function is
  configured, the accumulator keeps a copy of each input of a running batch and
  hands back the affected ones.
- The callback is `Fn(Compensation<I, T, E>) -> Fut + Send + Sync + 'static`
  with `Fut: Future<Output = Result<(), Box<dyn std::error::Error + Send + Sync>>> + Send + 'static`,
  so `?` converts any `std::error::Error + Send + Sync + 'static`.
- A compensation failure (an `Err` or a panic) emits
  `AccumulatorEvent::CompensationFailed { batch_id, job_ids, error }` only; it
  is never retried and never changes an outcome already delivered. Disposal
  (`closed()`) waits for pending compensation
  ([D-188](../../decisions.md#d-188-accumulator-compensation-runs-once-per-affected-batch)).
  One call can still start afterwards: a result that reached its `Submit` is
  compensated when that future is dropped without having read it, also after
  `closed()` resolved. Finish or drop every `Submit` before the process ends.

## Options and defaults

| Option | Type | Default | When omitted | Meaning |
| --- | --- | --- | --- | --- |
| batch function | `Fn(Batch<I>) -> Fut + Send + Sync + 'static` (`builder` argument) | **required** | — | `Fut: Future<Output = Result<Vec<Result<T, E>>, E>> + Send + 'static`; `I`, `T: Send + 'static`; `E: Send + Sync + 'static` (no `Clone`) |
| `max_batch_size` | `usize` | none | `build()` does not compile unless this or `weigh_by` is set ([D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time)). With `weigh_by` alone, batches close on weight, not count | Items per batch |
| `weigh_by` | `(Fn(&I) -> u32, u32, OverMaxPolicy)` | none: batches close on size and time only | Unweighted | Weight function, budget per batch, and over-max policy, given together ([weighted batching](./weighted-async-accumulator.md)) |
| `accumulation_interval` | `Duration` | none | `build()` does not compile without it | Window after the first item |
| `max_queued` | `usize` | 1,024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Up to 1,024 items wait; the next is refused per `overflow` | Queue bound. Zero is refused by `build()`, unlike a controller's. A bound below `max_batch_size` is a `ConfigError` too, because no batch could fill: a `max_batch_size` above 1,024 needs its own `max_queued` |
| `max_concurrent_batches` | `usize` | 1, the spec's candidate: the spec itself leaves the default `Undecided` | One batch at a time, the most conservative choice | Batching slots: batches running at once. Zero is refused by `build()` |
| `overflow` | `Overflow` | `Reject` | `QueueFull` at once | Queue-full behavior |
| `pre_admission_timeout`, `queue_wait_timeout` | `Duration` | not configured | No time limit before a batch | Stage timeouts before a batch. `pre_admission_timeout` is a `ConfigError` with `Overflow::Reject`, under which nobody waits |
| `item_execution_timeout` | `Duration` | not configured | A caller waits for its batch | Settles one caller; never stops the batch. Counts from the start of the item's batch. Use it to bound how long a caller waits for a result; compensation then sees `CallersGaveUp` for the callers that left |
| `batch_execution_timeout` | `Duration` | not configured | Callers wait for the batch function | Settles every pending caller; the batch function keeps running and keeps its slot. Use it when the batch as a whole has a time budget: compensation then sees `BatchTimedOut` with every item still waiting. Set both only with the item timeout shorter |
| `correlation` | `Correlation` | `positional()` | Positional | `positional_lenient()` fails only the missing tail; `keyed(input_key, output_key)` |
| `compensate` | `Fn(Compensation<I, T, E>) -> Fut` | none | Nothing is undone | Once per affected batch; requires `I: Clone` |
| `controller` | `impl Controller` (moved in) | none ([D-180](../../decisions.md#d-180-accumulators-accept-an-optional-controller)) | Batches are gated only by `max_concurrent_batches` | Gates each batch call; never closed by the accumulator |
| `clock`, `name` | — | `TokioClock`, generated | As elsewhere | As elsewhere |
| `on_event` | `Fn(&AccumulatorEvent) + Send + Sync + 'static` | none | No listener | Runs synchronously when a batch or item changes state, on the submitting or batching task: keep it cheap and hand slow work to a channel |
| `flush()` | `async fn(&self)` | — | — | Close the current batch now and await it (D-131) |

## Errors and outcomes

```rust
use limitful::{AsyncAccumulator, Error, TimeoutStage};

pub async fn price(prices: &AsyncAccumulator<String, u64, PriceError>, sku: String) -> String {
    match prices.submit(sku).await {
        Ok(cents) => format!("{cents}"),
        Err(Error::Task(PriceError::UnknownSku)) => "unknown sku".into(), // this item's own result
        Err(Error::Task(error)) => format!("this sku failed: {error}"),
        // The whole batch failed: every caller in it gets the same shared error.
        Err(Error::BatchFailed { batch_id, error }) => match *error {
            PriceError::Unavailable => "pricing down".into(),
            ref other => format!("batch {batch_id} failed: {other}"),
        },
        Err(Error::ContractViolation { reason }) => format!("batch returned bad results: {reason}"),
        Err(Error::QueueFull | Error::WaitingRoomFull) => "too busy".into(),
        Err(Error::TimedOut {
            stage: TimeoutStage::Execution,
        }) => "batch too slow; result will be discarded".into(),
        Err(Error::TimedOut { stage }) => format!("timed out during {stage:?}"),
        Err(Error::Cancelled { stage }) => format!("cancelled during {stage:?}"),
        Err(Error::Closed) => "shutting down".into(),
        Err(other) => other.to_string(),
    }
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
pub enum PriceError {
    #[error("unknown sku")]
    UnknownSku,
    #[error("pricing unavailable")]
    Unavailable,
}
```

## Cancellation and deadlines

Per-item signals never cancel a shared batch
([D-187](../../decisions.md#d-187-accumulator-item-and-instance-signals-have-distinct-effects)).
Because the batch runs on the accumulator's own task, Rust meets this exactly
for both signals and drops:

| Item is… | Token (`submit_with`) or dropping the `Submit` future | `close(Shutdown::CancelPending)` |
| --- | --- | --- |
| Queued | Removed; never joins a batch | `Cancelled { stage: Queued }` |
| In a running batch | That caller settles now (`Cancelled { stage: Executing }`); the batch continues; the value is discarded and offered to `compensate` | Batch's `cancellation()` token fires; every caller is `Cancelled`; compensation runs |

```rust
use limitful::{AsyncAccumulator, CancellationToken, Error, JobOptions, StartDeadline};
use std::time::Duration;

pub async fn lookup(
    geo: &AsyncAccumulator<String, (f64, f64), GeoError>,
    address: String,
    gone: CancellationToken,
) -> Result<(f64, f64), Error<GeoError>> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_millis(200)))
        .cancellation(gone);
    geo.submit_with(address, options).await
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("geocoder error")]
pub struct GeoError;
```

A start deadline, like `queue_wait_timeout`, ends an item that has not started
by then with `TimedOut { stage: QueueWait }`, also while its caller still
waits for room under `Overflow::Wait`; only `pre_admission_timeout` reports
`PreAdmission`. An item whose deadline is the very moment its batch starts
runs in that batch.

An accumulator has no `graceful_shutdown_period`: `close(CancelPending)` fires
the batch's token at once, and the library does not drop the batch function.

A batch function that should stop early on `CancelPending` passes
`batch.cancellation()` into its own code, which decides where stopping is safe:

```rust
use limitful::{AsyncAccumulator, Batch, CancellationToken};
use std::time::Duration;

pub fn exports(
    warehouse: Warehouse,
) -> Result<AsyncAccumulator<u64, Url, ExportError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |ids: Batch<u64>| {
        let warehouse = warehouse.clone();
        // Stops between files, never in the middle of one: unfinished ids come back as Interrupted.
        async move { warehouse.export_many(&ids, ids.cancellation()).await }
    })
    .max_batch_size(20)
    .accumulation_interval(Duration::from_millis(100))
    .max_queued(1_000)
    .build()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Warehouse;
pub struct Url;
#[derive(Debug, thiserror::Error)]
pub enum ExportError {
    #[error("export interrupted by shutdown")]
    Interrupted,
    #[error("export failed")]
    Failed,
}
impl Warehouse {
    async fn export_many(
        &self,
        ids: &[u64],
        stop: &CancellationToken,
    ) -> Result<Vec<Result<Url, ExportError>>, ExportError> {
        todo!()
    }
}
```

## Composition

```rust
use limitful::{AsyncAccumulator, Batch, ConfigError, Error, RateController, Retry};
use std::time::Duration;

// Retry one caller's item: each attempt is a fresh `submit`, so it may land in a different batch.
pub async fn resilient_score(
    scores: &AsyncAccumulator<u64, Score, MlError>,
    id: u64,
) -> Result<Score, Error<MlError>> {
    Retry::with_delay(Duration::from_millis(50))
        .run(|| scores.submit(id))
        .await
}

// Retry a whole batch: inside the batch function, around the downstream permit.
pub fn scorer(
    model: Model,
    model_api: RateController,
) -> Result<AsyncAccumulator<u64, Score, MlError>, ConfigError> {
    AsyncAccumulator::builder(move |ids: Batch<u64>| {
        let (model, model_api) = (model.clone(), model_api.clone());
        async move {
            let ids = ids.into_vec();
            let retry = Retry::with_delay(Duration::from_millis(200));
            // Each attempt takes one model-API permit and gives it back before the backoff (INV-6).
            match retry.run(|| model_api.run(model.score_many(&ids))).await {
                Ok(scores) => Ok(scores),
                Err(Error::Task(error)) => Err(error),
                Err(other) => Err(MlError::NotScored(other.to_string())), // admission failures, exhausted attempts
            }
        }
    })
    .max_batch_size(64)
    .accumulation_interval(Duration::from_millis(10))
    .max_queued(5_000)
    .max_concurrent_batches(2) // batching slots: held by a batch from start to finish, backoff included
    .build() // no `.controller(model_api)`: it would hold one permit across every attempt and backoff
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Model;
pub struct Score;
#[derive(Debug, thiserror::Error)]
pub enum MlError {
    #[error("model unavailable")]
    Unavailable,
    #[error("not scored: {0}")]
    NotScored(String),
}
impl Model {
    async fn score_many(&self, ids: &[u64]) -> Result<Vec<Result<Score, MlError>>, MlError> {
        todo!()
    }
}
```

- Retrying `submit` repeats that item's own failure. A whole-batch failure
  (`BatchFailed`) is not retried unless `classify` says so
  ([D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)).
- A **batching slot** (`max_concurrent_batches`) is the accumulator's own
  pipeline depth. A batch holds it until the batch function returns, retries
  included, because that batch is still running.
- A **downstream permit** (`model_api`, shared with every other caller of the
  model API) must be free during a backoff, so the retry takes it per attempt.
- **Counterexample:** `.controller(model_api)` plus a retry inside the batch
  function. The controller encloses the whole batch function, so one permit is
  held across every attempt and every backoff, violating INV-6. The same goes
  for `limit.run(async { retry.run(..).await })`. Use `.controller(..)` only
  for a batch function that does not retry
  ([recipe above](#share-a-database-budget-between-batches-and-ordinary-queries)).

## Observability

```rust
use limitful::{AccumulatorEvent, AsyncAccumulator};

pub fn watch_batches(acc: &AsyncAccumulator<u64, Vec<u8>, BlobError>) -> limitful::Subscription {
    acc.subscribe(|event| match event {
        AccumulatorEvent::BatchStarted { size, reason, .. } => {
            metrics::histogram!("blobs.batch_size", "reason" => format!("{reason:?}"))
                .record(*size as f64);
        }
        AccumulatorEvent::BatchFinished { ok, duration, .. } => {
            metrics::histogram!("blobs.batch_seconds", "ok" => ok.to_string())
                .record(duration.as_secs_f64());
        }
        AccumulatorEvent::CompensationFailed {
            batch_id, error, ..
        } => eprintln!("batch {batch_id}: compensation failed: {error}"),
        _ => {}
    })
}

pub fn depth(acc: &AsyncAccumulator<u64, Vec<u8>, BlobError>) -> (usize, usize, usize, usize) {
    let s = acc.snapshot();
    // Waiting for queue room, queued, in the batch that is forming, batches not yet returned.
    (
        s.waiting,
        s.queued,
        s.current_batch_size,
        s.in_flight_batches,
    )
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("blob error")]
pub struct BlobError;
```

## Testing

```rust
use limitful::{AsyncAccumulator, Batch};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

fn recording_doubler(
    window: Duration,
) -> anyhow::Result<(AsyncAccumulator<u32, u32, Never>, Arc<Mutex<Vec<Vec<u32>>>>)> {
    let seen: Arc<Mutex<Vec<Vec<u32>>>> = Arc::default();
    let record = seen.clone();
    let doubler = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        let record = record.clone();
        async move {
            let items = batch.into_vec();
            record.lock().unwrap().push(items.clone());
            Ok::<_, Never>(items.into_iter().map(|n| Ok(n * 2)).collect())
        }
    })
    .max_batch_size(10)
    .accumulation_interval(window)
    .max_queued(100)
    .build()?;
    Ok((doubler, seen))
}

#[tokio::test(start_paused = true)]
async fn concurrent_callers_share_one_batch_after_the_window() -> anyhow::Result<()> {
    let (doubler, seen) = recording_doubler(Duration::from_millis(20))?;
    let start = Instant::now();
    let (a, b, c) = tokio::join!(doubler.submit(1), doubler.submit(2), doubler.submit(3));
    assert_eq!((a?, b?, c?), (2, 4, 6));
    assert_eq!(*seen.lock().unwrap(), vec![vec![1, 2, 3]]); // one call, all three items
    assert_eq!(start.elapsed(), Duration::from_millis(20)); // closed by the window, in virtual time
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn flush_closes_the_partial_batch_without_waiting_for_the_window() -> anyhow::Result<()> {
    let (doubler, seen) = recording_doubler(Duration::from_secs(60))?;
    let start = Instant::now();
    let submitted = futures::future::join_all([1, 2, 3].map(|n| doubler.submit(n)));
    let (results, ()) = futures::future::join(submitted, doubler.flush()).await;
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(*seen.lock().unwrap(), vec![vec![1, 2, 3]]);
    assert_eq!(start.elapsed(), Duration::ZERO); // the 60 s window never ran
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("never happens")]
enum Never {}
```

`unwrap()` on a test-local mutex is deliberate; production examples never
unwrap.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Batch function | `(inputs, context) => Outcome[]` | — | `Fn(Batch<I>) -> Fut<Result<Vec<Result<T, E>>, E>>`; `Batch` derefs to `[I]` and carries the cancellation token | [RS-003](./decisions.md#rs-003-how-does-work-receive-its-input) |
| Whole-batch error | Rejected promise | — | `Err(E)` from the batch reaches every caller as `Error::BatchFailed { batch_id, error: Arc<E> }`, distinct from a per-item `Task(E)`; no `E: Clone` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Per-item signal | `signal` in submit options | — | Token in `submit_with`, or drop the `Submit` future; both match D-187 | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Flush | `flush(): Promise<Outcome<void, FlushError>>` | — | `async fn flush(&self)`; never fails | — |
| Compensation input | Affected inputs and results | — | Owned `Compensation<I, T, E>` with only affected items; requires `I: Clone` | — |
| Streams | — | — | tokio-stream `chunks_timeout` for single-producer pipelines | [RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators) |
| Contract violation | `contract` error | `ContractViolationError` | `Error::ContractViolation { reason }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
