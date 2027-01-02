# Controllers: the shared surface

Every controller — [`RateController`](./rate-controller.md),
[`ThroughputController`](./throughput-controller.md), a
[`DynamicGroupController`](./dynamic-group-controller.md) group — accepts work
the same way. This page is the Rust form of the
[shared controller contract](../../subsystems/controller-contract.md); what a
slot or a credit *means* stays on each controller's page.

| You want to | Call |
| --- | --- |
| Run one job and await its outcome | `controller.run(future)` |
| …with an id, priority, cost, deadline, or cancellation | `controller.run_with(JobOptions, future)` |
| Give a limited operation a name and reuse it | `controller.wrap(f)` → `Controlled`, then `.call(input)` |
| Let the job finish even if you stop waiting | `controller.spawn(future)` → `JobHandle`, then `detach()` |
| Shed load before submitting | `can_start_now(&opts)`, `estimated_start_at(&opts)` |
| Read state | `snapshot()`; observe with `on_event` / `subscribe` |
| Shut down | `close(Shutdown::Drain)`, then `closed().await` |

## Submit work with `run`

```rust
use limitful::{Error, RateController};

pub async fn load_invoice(
    limit: &RateController,
    db: &Db,
    id: InvoiceId,
) -> Result<Invoice, Error<DbError>> {
    // The future borrows `db`; it starts only when admitted, in this task.
    limit.run(db.invoice(id)).await
}

// --- application types assumed by this example ---
pub struct Db;
#[derive(Clone, Copy)]
pub struct InvoiceId(pub u64);
pub struct Invoice;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn invoice(&self, id: InvoiceId) -> Result<Invoice, DbError> {
        todo!()
    }
}
```

`run` accepts any `Future<Output = Result<T, E>>` and returns a named future,
[`Run<F>`](#cancel-safety), whose output is `Result<T, limitful::Error<E>>`.
There is no `Send` or `'static` requirement: the future is polled by the task
that awaits `run`. Infallible work returns `Ok::<_, std::convert::Infallible>(value)`.

`run` is lazy too. Calling it does nothing until the `Run` is awaited; the job
is submitted on the first poll, which is when admission (queue bound,
deadline, overflow) is decided. Your future is first polled only after it is
admitted. Pass an `async fn` call or an `async { .. }` block; a plain function
that returns a future may already have done work when it was called
(reqwest's `send()` starts its timeout; `tokio::spawn` starts the task), so
call it inside the block: `limit.run(async { client.get(url).send().await })`.

## Per-call options: `JobOptions`

```rust
use limitful::{CancellationToken, Error, JobOptions, StartDeadline, ThroughputController};
use std::time::Duration;

pub async fn render_report(
    pace: &ThroughputController,
    renderer: &Renderer,
    report: &ReportRequest,
    request_cancelled: CancellationToken,
) -> Result<Pdf, Error<RenderError>> {
    let options = JobOptions::new()
        .id(format!("report-{}", report.id)) // shows up in events; not a dedup key
        .priority(5) // selection order among queued work only
        .cost(report.pages) // ThroughputController: credits spent at launch
        .deadline(StartDeadline::within(Duration::from_millis(500))) // must *start* within 500 ms
        .cancellation(request_cancelled);
    pace.run_with(options, renderer.render(report)).await
}

// --- application types assumed by this example ---
pub struct Renderer;
pub struct ReportRequest {
    pub id: u64,
    pub pages: u32,
}
pub struct Pdf;
#[derive(Debug, thiserror::Error)]
#[error("render failed")]
pub struct RenderError;
impl Renderer {
    async fn render(&self, report: &ReportRequest) -> Result<Pdf, RenderError> {
        todo!()
    }
}
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `id` | `impl Into<JobId>` | generated | Correlation id in events. Not an idempotency key |
| `priority` | `i32` | `0` | A higher number starts first; equal priorities start first in, first out. So that low priorities cannot starve, the oldest queued job is started after at most 8 consecutive starts that overtook it. Order among *queued* work only; never bypasses a gate ([D-112](../../decisions.md#d-112-priority-is-optional-banded-and-protected-by-aging)) |
| `cost` | `u32` | unset (counts as `1`) | `ThroughputController`: credits spent at launch, never refunded. Rate-limited controllers: see the table below ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)) |
| `deadline` | `StartDeadline::within(Duration)` or `::at(tokio::time::Instant)` | none | Latest acceptable **start** ([D-115](../../decisions.md#d-115-deadline-aware-admission-rejects-at-submission-with-controller-bounded-accuracy)). `within(d)` is measured from each submission, so a cloned `JobOptions` restarts it for every job or retry attempt; `at(instant)` is one absolute budget shared by every job that carries it |
| `cancellation` | `CancellationToken` | none | Caller cancellation; see [below](#cancellation-and-deadlines) |

Options are evaluated once, at submission, and never change afterwards. An
invalid option returns `Err(Error::InvalidJobOptions { reason })` at
submission — it is never silently ignored. `cost` is the sharpest case
([controller contract](../../subsystems/controller-contract.md#cost-means-different-things)):

| `cost` | `ThroughputController` (and throughput groups) | `RateController` (and rate groups) |
| --- | --- | --- |
| not set | Spends 1 credit | Accepted |
| `.cost(1)` | Spends 1 credit | `InvalidJobOptions`: any explicit cost is refused until weighted concurrency is decided, as in TypeScript |
| `.cost(0)` | `InvalidJobOptions` | `InvalidJobOptions` |
| `.cost(n)`, `n > 1` | Spends `n` credits; `InvalidJobOptions` if `n` exceeds the most the strategy can hold (`limit`, or a token bucket's `capacity`) or the quota's capacity, because it could never start | `InvalidJobOptions` |

The same rule covers time. A job that something must time (a deadline, any
timeout of its controller, a grace period, a sampler, and every job of a
throughput limit) is refused with `InvalidJobOptions` when it is submitted
where nothing can time it: outside a tokio runtime, or on a runtime built
without `enable_time`. `#[tokio::main]` and `#[tokio::test]` enable time. A
`Clock` of your own that needs none of tokio's timers, such as `ManualClock`,
works on a runtime without them. A call that shares a job follows the rule
for its own deadline, whether it starts the job or joins one. Tokio tells of
a missing timer only by panicking, so the first such submission on a runtime
panics inside and catches it: your panic hook sees that panic, and under
`panic = "abort"` the process ends there.

`StartDeadline::at` takes a `tokio::time::Instant`, the clock every Limitful
timer reads ([RS-015](./decisions.md#rs-015-how-is-time-injected-and-tested)).
To give two gates or several attempts one budget, compute the instant once:
`StartDeadline::at(Instant::now() + Duration::from_millis(250))`.

## Wrap a function you call from many places

`wrap` binds a function to the controller's budget and returns a
[`Controlled`](#generic-code-the-controller-trait) value you can store, clone,
and call. It shares the controller's queue: wrapping never creates a budget.

```rust
use limitful::{Error, RateController};

pub struct Ledger {
    db_limit: RateController,
}

impl Ledger {
    pub async fn post_all(
        &self,
        db: &Db,
        entries: Vec<Entry>,
    ) -> Vec<Result<EntryId, Error<DbError>>> {
        let post = self
            .db_limit
            .wrap(|entry: Entry| db.insert_entry(entry))
            .name("post-entry") // the `task_name` of this wrapper's job events
            .deduplicate_by(|entry| entry.idempotency_key.clone()); // a queued duplicate fails with AlreadyQueued
        futures::future::join_all(entries.into_iter().map(|entry| post.call(entry))).await
    }
}

// --- application types assumed by this example ---
pub struct Db;
pub struct Entry {
    pub idempotency_key: String,
}
pub struct EntryId;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn insert_entry(&self, entry: Entry) -> Result<EntryId, DbError> {
        todo!()
    }
}
```

- The signature is
  `fn wrap<I, F, Fut, T, E>(&self, f: F) -> Controlled<I, F> where F: Fn(I) -> Fut, Fut: Future<Output = Result<T, E>>`.
  The wrapped function takes exactly one input `I`; several arguments become a
  tuple or a struct ([RS-003](./decisions.md#rs-003-how-does-work-receive-its-input)).
- `call(input)` and `call_with(input, JobOptions)` return the same `Run`
  future as `run`, here a `Run<Call<I, F, Fut>>`. `spawn(input)` and
  `spawn_with` detach; they run the function in the job's task, so they need
  `I: Send + 'static` and `F: Send + Sync + 'static`.
- The function is called **when the job starts**, not when you call `call`.
  A job that is refused, that times out in the queue or that is cancelled
  there drops its input and runs nothing of yours. So a plain function that
  returns a future (`client.post(..).send()`, `tokio::spawn`) is as safe to
  wrap as an `async fn`. With `run` you get the same by building the operation
  inside `async { .. }`.
- `deduplicate_by` covers **queued** work only. A duplicate is rejected, never
  attached to the first call's result ([D-184](../../decisions.md#d-184-optional-queued-job-deduplication-rejects-duplicates)).
  To attach it instead, [coalesce](#coalesce-concurrent-identical-calls).
  Keys belong to a wrapper, so two wrappers with equal keys do not collide.
  Wrappers with the same `name` on one controller share their keys. A wrapper
  without a name shares them with its clones only, so a wrapper that you make
  anew for every call needs a name to find its duplicates. Send the same
  idempotency key downstream: queue deduplication cannot prove a request did
  not already reach the service.

### Storing a wrapper

`Controlled<I, F>` is a named type, but `F` is your closure's type, which you
cannot write in a struct field. Pick one of three shapes:

```rust
use limitful::{Call, Controlled, Error, RateController, Run};
use std::{future::Future, pin::Pin, sync::Arc};

// 1. Keep the controller handle; wrap where you call. Wrappers are cheap, and
//    two wrappers with the same name share one deduplication namespace. The
//    name is what joins them: without one, each new wrapper has its own keys.
pub struct Ledger {
    db: Arc<Db>,
    db_limit: RateController,
}

impl Ledger {
    pub async fn post(&self, entry: Entry) -> Result<EntryId, Error<DbError>> {
        let db = Arc::clone(&self.db);
        let post = self
            .db_limit
            .wrap(move |entry: Entry| {
                let db = Arc::clone(&db);
                async move { db.insert_entry(entry).await }
            })
            .name("post-entry")
            .deduplicate_by(|entry| entry.idempotency_key.clone());
        post.call(entry).await
    }
}

// 2. A generic field: the closure type stays a type parameter.
pub struct Poster<F> {
    pub post: Controlled<Entry, F>,
}

impl<F, Fut> Poster<F>
where
    F: Fn(Entry) -> Fut,
    Fut: Future<Output = Result<EntryId, DbError>>,
{
    pub fn post(&self, entry: Entry) -> Run<Call<Entry, F, Fut>> {
        self.post.call(entry)
    }
}

// 3. A boxed function: one concrete, nameable type, at one allocation per call.
pub type PostFuture = Pin<Box<dyn Future<Output = Result<EntryId, DbError>> + Send>>;
pub type PostFn = Box<dyn Fn(Entry) -> PostFuture + Send + Sync>;

pub struct BoxedPoster {
    pub post: Controlled<Entry, PostFn>,
}

pub fn boxed_poster(db_limit: &RateController, db: Arc<Db>) -> BoxedPoster {
    let f: PostFn = Box::new(move |entry: Entry| {
        let db = Arc::clone(&db);
        Box::pin(async move { db.insert_entry(entry).await })
    });
    BoxedPoster {
        post: db_limit.wrap(f).name("post-entry"),
    }
}

// --- application types assumed by this example ---
pub struct Db;
pub struct Entry {
    pub idempotency_key: String,
}
pub struct EntryId;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn insert_entry(&self, entry: Entry) -> Result<EntryId, DbError> {
        todo!()
    }
}
```

## Coalesce concurrent identical calls

`share_job_by(key)` turns a wrapper into a `Coalesced` value. While a job for a
key is queued or running, another call with that key does not start a job: it
attaches to the one already there and gets the same outcome. A burst of
identical reads costs one queue entry, one slot, and one call downstream
([D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls), [RS-021](./decisions.md#rs-021-how-does-rust-expose-call-coalescing)).

```rust
use limitful::{Coalesced, Error, RateController};
use std::{future::Future, pin::Pin, sync::Arc};

pub type SettingsFuture = Pin<Box<dyn Future<Output = Result<Settings, SettingsError>> + Send>>;
pub type LoadSettings = Box<dyn Fn(TenantId) -> SettingsFuture + Send + Sync>;

/// Build it once at startup and share it: identical calls meet only through
/// this value and its clones, never through a wrapper built per request.
#[derive(Clone)]
pub struct SettingsClient {
    load: Coalesced<TenantId, LoadSettings>,
}

impl SettingsClient {
    pub fn new(limit: &RateController, service: Arc<SettingsService>) -> Self {
        let load: LoadSettings = Box::new(move |tenant| {
            let service = Arc::clone(&service);
            Box::pin(async move { service.fetch(tenant).await })
        });
        let load = limit
            .wrap(load)
            .name("tenant-settings")
            .share_job_by(|tenant: &TenantId| tenant.to_string());
        Self { load }
    }

    /// A burst of requests for one tenant costs one call to the settings service.
    /// Every caller gets the same outcome; a service error arrives as `Error::Task(Arc<E>)`.
    pub async fn get(&self, tenant: TenantId) -> Result<Settings, Error<Arc<SettingsError>>> {
        self.load.call(tenant).await
    }
}

// --- application types assumed by this example ---
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u64);
impl std::fmt::Display for TenantId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}
#[derive(Clone, Debug)]
pub struct Settings {
    pub theme: String,
}
#[derive(Debug, thiserror::Error)]
#[error("settings service failed")]
pub struct SettingsError;
pub struct SettingsService;
impl SettingsService {
    async fn fetch(&self, tenant: TenantId) -> Result<Settings, SettingsError> {
        todo!()
    }
}
```

- **Store it.** Keys belong to the `Coalesced` value and its clones, not to the
  wrapper's name, so two separately wrapped functions never attach to each
  other. A wrapper built per request coalesces nothing.
- **The outcome is shared.** `call` and `call_with` return a `CoalescedCall<T, E>`
  future with output `Result<T, Error<Arc<E>>>`. `T` is cloned to each caller,
  and your error is shared through `Arc`, as in `Error::BatchFailed`. A failure
  reaches every attached caller; nobody retries it on their own.
- **The job runs as a task**, because it must outlive whichever caller leaves
  first. So the function, its future, the input, and the value must be
  `Send + 'static`, `T: Clone + Sync`, and `E: Sync`.
- **Leaving detaches one caller.** Cancelling or dropping a `CoalescedCall` gives
  that caller its cancelled outcome. When the last caller leaves, the job is
  cancelled: removed from the queue at once if it has not started, its work
  future dropped if running
  ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
- **The slot of abandoned running work comes back a little later.** The work
  lives in a task on the runtime of the call that started the job, and only that
  task can drop it. The work is dropped, and the slot freed, when that runtime
  next runs the task: not before the caller's drop returns, and not at all while
  the runtime stands still. Keep it running, and expect a call made right away
  to find the slot still taken. A plain `run` future frees its slot as it is
  dropped.
- **A job nobody wants never starts.** The controller looks at the callers
  before it starts the job: when every caller has left, has a fired token, or
  has a deadline that passed, the job is removed and never runs, even if no
  caller was polled since (INV-7). With deadlines only, it leaves the queue
  when the latest of them passes.
- **Nothing is cached.** Once the job has ended, the next call with the key
  starts a new job, even a call made by a listener that hears `JobFinished`. A
  panic in the job is raised again in every attached caller.
- **Each caller keeps its own `deadline`, `id` and `cancellation`**, the first
  caller included ([D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation)).
  A caller whose deadline passes before the job starts leaves with
  `TimedOut { stage: QueueWait }`, or `DeadlineUnreachable` when that is
  provable at submission. The job stays for the others; when the last caller
  leaves, the job is cancelled. A start that comes after a caller's deadline
  is a timeout for that caller, even when the job runs for the others. A job
  that has already started meets every joining caller's deadline, even one
  that is already past. The shared job's id is the first caller's: when that
  caller is refused for its deadline while others have joined, no
  `JobRejected` is emitted, because the job goes on under that id, and
  `totals.rejected` does not count it.
- **A token that has already fired** gives `Cancelled { stage: PreAdmission }`
  and one `JobFinished` event under the caller's id, as for a plain call. The
  caller never attaches.
- **`priority` and `cost` are rejected** with `Error::InvalidJobOptions`: one
  job cannot have two of either.
- **Work must not call its own key.** The inner call joins the job that is
  waiting for it, so neither ever ends, however many slots are free, unless an
  `execution_timeout` stops the job.
- **Callers per job are not bounded.** `max_queued` and
  `Overflow::Wait { max_waiting }` count jobs, not the callers attached to one,
  and no snapshot counts them. Bound them where requests enter.
- **Deduplication or coalescing, not both.** `deduplicate_by` returns a wrapper
  that has no `share_job_by`, so the mix does not compile. Deduplication refuses
  a duplicate; coalescing answers it.
- **Each attachment emits `ControllerEvent::CallCoalesced`** with the shared
  job's `job_id` and the joining caller's `caller_id`; the job itself emits its
  events once.

Use it for idempotent reads: settings, a product page, a token refresh. A write
that must happen once per caller wants `deduplicate_by` or no duplicate policy.

## Detached jobs: `spawn`

```rust
use limitful::{Error, JobHandle, RateController};
use std::sync::Arc;

pub fn send_receipt_email(
    limit: &RateController,
    mailer: Arc<Mailer>,
    to: String,
) -> JobHandle<(), MailError> {
    // Runs as a tokio task: it runs even if nobody awaits the handle.
    limit.spawn(async move { mailer.send_receipt(&to).await })
}

pub async fn checkout(limit: &RateController, mailer: Arc<Mailer>) -> Result<(), Error<MailError>> {
    let email = send_receipt_email(limit, mailer, "ada@example.com".into());
    email.await // or `email.detach()` to fire and forget; the outcome still appears in events
}

// --- application types assumed by this example ---
pub struct Mailer;
#[derive(Debug, thiserror::Error)]
#[error("mail error")]
pub struct MailError;
impl Mailer {
    async fn send_receipt(&self, to: &str) -> Result<(), MailError> {
        todo!()
    }
}
```

`spawn<F, T, E>(&self, work: F) -> JobHandle<T, E>` requires
`F: Future<Output = Result<T, E>> + Send + 'static` **and** `T: Send + 'static`,
`E: Send + 'static`, because the output crosses from the spawned task to the
handle. It needs a running tokio runtime (it panics outside one, like
`tokio::spawn`). Dropping a `JobHandle` detaches it — the
job is not cancelled. That is how to let work finish when its caller leaves:
`spawn` it, then `detach()` or drop the handle. `JobHandle::cancel()` removes a
queued job before it returns, so its place is free for the next one; for a
running job it drops the work future and the handle resolves
to `Err(Cancelled { stage: Executing })` at once
([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
A panic inside spawned work is resumed in the task that awaits the handle.

## Cancellation and deadlines

A caller who cancels stops the work. Queued work is removed. Running work is
**dropped**: the work future is never polled again, the caller gets
`Cancelled { stage: Executing }` at once, and the slot is released because the
work has ended. An `execution_timeout` stops work the same way
([RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182)).

| Stage | `JobOptions::cancellation(token)` with `run` | Same token with `spawn`, or `JobHandle::cancel()` | Dropping the `run` future |
| --- | --- | --- | --- |
| Not submitted yet (the token fired before the first poll of `run`, or before `spawn` was called) | `Cancelled { stage: PreAdmission }`, never enters | Same | Nothing was submitted |
| Waiting for queue room | `Cancelled { stage: PreAdmission }`, never enters | Same | Removed, never enters |
| Queued | Removed, never runs; `Cancelled { stage: Queued }` | Same | Removed, never runs |
| Executing | Work future dropped; `Cancelled { stage: Executing }` at once; slot released | Same | Work future dropped; slot released |

- **Work handed elsewhere can still complete.** Dropping a future does not
  stop a task it spawned, a `spawn_blocking` closure, or a request a server has
  already received. So the outcome of a cancelled write is unknown: send an
  idempotency key and reconcile.
- **A drop takes effect between polls.** A poll already running finishes first,
  and blocking code inside a future is never interrupted.
- **A fired token needs no poll to count.** A job whose token has fired never
  starts, even if the task that awaits it is busy, and it holds no place
  against a newcomer: the controller removes it before it answers `QueueFull`
  or `WaitingRoomFull`.
- **To let work finish when the caller leaves**, `spawn` it without the
  caller's token, then `detach()` or drop the `JobHandle`. Dropping a handle
  never cancels.

```rust
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, RateController, StartDeadline, TimeoutStage,
};
use std::time::Duration;

pub async fn search(
    limit: &RateController,
    index: &Index,
    query: &str,
    client_gone: CancellationToken,
) -> Result<Hits, String> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_millis(300))) // don't start a search the client won't wait for
        .cancellation(client_gone);

    match limit.run_with(options, index.search(query)).await {
        Ok(hits) => Ok(hits),
        Err(Error::DeadlineUnreachable) => Err("busy: rejected without queueing".into()),
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait,
        }) => Err("busy: waited past the deadline".into()),
        Err(Error::Cancelled {
            stage: CancelStage::Queued | CancelStage::PreAdmission,
        }) => Err("client left before we started".into()),
        Err(Error::Cancelled {
            stage: CancelStage::Executing,
        }) => Err("client left; the running search was stopped".into()),
        Err(Error::Task(error)) => Err(format!("search failed: {error}")),
        Err(other) => Err(other.to_string()),
    }
}

// --- application types assumed by this example ---
pub struct Index;
pub struct Hits;
#[derive(Debug, thiserror::Error)]
#[error("index error")]
pub struct IndexError;
impl Index {
    async fn search(&self, query: &str) -> Result<Hits, IndexError> {
        todo!()
    }
}
```

Timeouts are per stage and configured on the controller, never as one bare
`timeout` ([D-035](../../decisions.md#d-035-timeout-scopes-are-distinct-per-lifecycle-stage)):

| Builder option | Window | On expiry |
| --- | --- | --- |
| `pre_admission_timeout` | Waiting for queue room (`Overflow::Wait`) | `TimedOut { stage: PreAdmission }`; never enters |
| `queue_wait_timeout` | Queued | Removed permanently; `TimedOut { stage: QueueWait }` |
| `execution_timeout` | Running | The work future is **dropped** (never polled again); `TimedOut { stage: Execution }`; slot released. The outcome of a write is then unknown: treat it as ambiguous and reconcile, as the [README's payments example](./README.md#advanced-the-same-controller-every-seam) does |

A `deadline` is checked twice: at submission, where a controller rejects only
when it can **prove** the start is too late (`DeadlineUnreachable`), and again
just before launch, where an expired deadline is a `QueueWait` timeout, also
for a caller that is still waiting for queue room. A `RateController` rejects
at submission only a deadline that has already passed.

**Each runtime times its jobs.** A controller keeps one timer task on each
runtime that has a job of it which needs a timer, whether that job was spawned
there or is awaited there. A job needs a timer when it has a deadline, or when
its controller has a timeout, a grace period, a sampler or a throughput limit.
A plain job of a controller without any of these gets none, so it can run on a
runtime without a time driver. The task sleeps until the next moment at which something is due: a
deadline or a stage timeout, the next eligible start, the end of a grace
period, or a sample. So queued jobs share one armed wake-up on a runtime
([D-166](../../decisions.md#d-166-throughputcontroller-uses-one-bounded-event-driven-scheduler));
only running work also has a sleep of its own, for its execution timeout. Each
task acts for the whole controller, so a controller shared by several runtimes
keeps every timeout when one of them is idle, blocked or shut down. A future
that moves to another runtime takes its job's timers with it at its next poll.
Two things follow:

- A job with a deadline, or on a controller with a timeout, a grace period, a
  sampler or a throughput limit, must be submitted from inside a tokio
  runtime. Outside one it is refused with `InvalidJobOptions`.
- A `run` future that is not polled does not report its timeout until it is
  polled again. A queued or waiting job is still taken out and announced when
  its time is up, as long as its runtime, or another one with a timer task of
  the controller, is driven. A running job keeps its slot until its work is
  dropped, which takes a poll.

A `DynamicGroupController` keeps these timer tasks **for each group**. A job of
one group is timed by the runtimes that have jobs of that group, not by a
runtime that only serves other groups. Its `closed()` times every group's
shutdown.

## Errors and outcomes

```rust
use limitful::{Error, RateController};

pub async fn sync_customer(limit: &RateController, crm: &Crm, id: &str) -> anyhow::Result<()> {
    match limit.run(crm.sync(id)).await {
        Ok(()) => Ok(()),
        // Refused at admission: never queued, never polled. Shed it.
        Err(error) if error.is_rejection() => {
            eprintln!("shed {id}: {error}");
            Ok(())
        }
        // Everything else (including your CrmError inside Error::Task) converts with `?`.
        Err(error) => Err(error.into()),
    }
}

// --- application types assumed by this example ---
pub struct Crm;
#[derive(Debug, thiserror::Error)]
#[error("crm error")]
pub struct CrmError;
impl Crm {
    async fn sync(&self, id: &str) -> Result<(), CrmError> {
        todo!()
    }
}
```

| Variant | When | Did your future start? | `is_rejection()` | Worth retrying later? |
| --- | --- | --- | --- | --- |
| `QueueFull` | Queue full and overflow is `Reject` (the default) | No | `true` | Yes, after backoff |
| `WaitingRoomFull` | `Overflow::Wait` and its `max_waiting` is also full | No | `true` | Yes, after backoff |
| `DeadlineUnreachable` | The start deadline is provably unreachable | No | `true` | Only with a later deadline |
| `AlreadyQueued { key }` | `deduplicate_by` found the key queued | No | `true` | No: the queued twin will run |
| `InvalidJobOptions { reason }` | Bad or unsupported `JobOptions` (for example `cost` on `RateController`), or a timed job submitted where no tokio timer runs | No | `true` | No: a bug in the call |
| `UnmatchedGroup { group }` | `DynamicGroupController`: `configure_group` returned `GroupPolicy::reject()` for the key | No | `true` | No: a routing bug |
| `InvalidGroupConfiguration { group, reason }` | The group's policy could not build its controller | No | `true` | No: a bug in the group policy |
| `GroupCapacityReached { .. }` | `DynamicGroupController` at `max_active_groups` | No | `true` | Yes, after idle groups expire |
| `Closed` | Submitted after `close` (INV-10) | No | `true` | No: this controller is shutting down for good |
| `TimedOut { stage: PreAdmission }` | Waited for queue room too long | No | `false` | Yes, after backoff |
| `TimedOut { stage: QueueWait }` | Queued too long, or the deadline passed before launch | No | `false` | Yes, after backoff |
| `TimedOut { stage: Execution }` | Ran past `execution_timeout`; no longer polled | **Yes** — outcome unknown | `false` | Only if the work is idempotent |
| `Cancelled { stage: PreAdmission \| Queued }` | Your token fired before launch: `PreAdmission` if the job had not entered the queue (the token had already fired at submission, or the caller was waiting for room), `Queued` if it had. Or shutdown cancelled the queued job (shutdown gives `Queued` only: callers still waiting for room get `Closed`) | No | `false` | No: cancellation is terminal (INV-5) |
| `Cancelled { stage: Executing }` | Your token fired, `JobHandle::cancel()` was called, or shutdown stopped it while it ran; the work future was dropped | **Yes** — outcome unknown | `false` | No: cancellation is terminal |
| `BatchFailed { batch_id, error }` | Accumulators only: the whole batch failed; every caller in it gets the same `Arc<E>` | Yes (the batch ran) | `false` | Your call: classify the shared error |
| `ContractViolation { reason }` | Accumulators only: the batch returned the wrong number of results, or unmatched keys; `flatten` returns it too, for a batch error it cannot hand over | Yes (the batch ran) | `false` | No: a bug in the batch function |
| `RetryExhausted { errors, ended_by }` | Only from [`Retry`](./retry-decorator.md): no attempt was left, a failure that `Retry` declined to repeat followed earlier failures, or a refusal or a deadline ended it after an attempt may have run (`ended_by`) | Inspect `errors` — every attempt may have been refused | `false` | No: the policy already did |
| `Task(E)` | Your future returned `Err(E)` | Yes | `false` | Your call: classify `E` |

`is_rejection()` is `true` exactly for the variants the controller refused at
admission — the job was never queued — which are also the reasons a
`JobRejected` event carries. A job that timed out or was cancelled while
waiting also never started, but it is not a rejection.

`RetryExhausted { errors, ended_by }` keeps every attempt's error, oldest
first, one per attempt, so you can tell "the service failed three times" from
"we never got a slot". A deadline or a closed controller that ended retrying
early is not an attempt: it is in `ended_by`.

```rust
use limitful::Error;

pub fn describe(error: &Error<PaymentError>) -> String {
    match error {
        Error::RetryExhausted { errors, ended_by } => {
            let started = errors
                .iter()
                .filter(|e| matches!(e, Error::Task(_)))
                .count();
            let refused = errors.iter().filter(|e| e.is_rejection()).count();
            let ending = match ended_by {
                Some(ending) => format!("; then: {ending}"),
                None => String::new(),
            };
            format!(
                "{} attempts: {started} reached the gateway, {refused} were refused at admission{ending}",
                errors.len()
            )
        }
        other => other.to_string(),
    }
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("payment failed")]
pub struct PaymentError;
```

`Error<E>` implements `std::error::Error` when `E` does, so `?` converts it
into `anyhow::Error` or `Box<dyn Error>`. A message never repeats what
`source()` returns, so a report of the whole chain (`{:#}` with `anyhow`)
names each cause once: `Error::Task(e)` prints `e`'s own message and passes on
`e`'s source, while `BatchFailed` prints only what it adds ("batch b1 failed")
and returns the batch error from `source()`. Your own error stays typed in
`Error::Task(e)`; match it there rather than searching the chain for it.
Configuration mistakes are a separate `ConfigError`, returned from `build()`.
A panic in inline work unwinds through `run` into your task, exactly as it
would without Limitful; the controller still releases the slot and reports
`JobOutcome::Panicked`.

### When your error is boxed or `anyhow::Error`

Neither `Box<dyn Error + Send + Sync>` nor `anyhow::Error` implements
`std::error::Error`, so with one of them as `E`, `Error<E>` does not either and
`?` alone does not compile. For a boxed error the compiler says that
`dyn Error + Send + Sync` is not `Sized`. Convert with a function of your own,
used as `limit.run(work).await.map_err(boxed_error)?`.

A plain `other.to_string()` is not enough: the messages of `RetryExhausted` and
`BatchFailed` leave your error out, because `source()` returns it. The function
has to take it out of those two:

```rust
use limitful::{Error, RateController, Shutdown};
use std::sync::Arc;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub fn boxed_error(error: Error<BoxError>) -> BoxError {
    match error {
        Error::Task(e) => e,
        Error::RetryExhausted { mut errors, .. } => match errors.pop() {
            Some(last) => boxed_error(last),
            None => "no attempt was made".into(),
        },
        Error::BatchFailed { batch_id, error } => {
            format!("batch {batch_id} failed: {error}").into()
        }
        other => other.to_string().into(),
    }
}

pub fn anyhow_error(error: Error<anyhow::Error>) -> anyhow::Error {
    let outcome = error.to_string();
    match error {
        Error::Task(e) => e,
        Error::RetryExhausted { mut errors, .. } => match errors.pop() {
            Some(last) => anyhow_error(last).context(outcome),
            None => anyhow::Error::msg(outcome),
        },
        Error::BatchFailed { error, .. } => anyhow::anyhow!("{outcome}: {error:#}"),
        _ => anyhow::Error::msg(outcome),
    }
}

fn down() -> std::io::Error {
    std::io::Error::other("card network down")
}

#[test]
fn your_error_survives_retrying_and_a_failed_batch() {
    let retried = boxed_error(Error::RetryExhausted {
        errors: vec![Error::Task(down().into())],
        ended_by: None,
    });
    assert!(retried.downcast_ref::<std::io::Error>().is_some());

    let retried = anyhow_error(Error::RetryExhausted {
        errors: vec![Error::Task(down().into())],
        ended_by: None,
    });
    assert!(retried.downcast_ref::<std::io::Error>().is_some());
    assert_eq!(
        format!("{retried:#}"),
        "failed after 1 attempt: card network down"
    );

    let batched = boxed_error(Error::BatchFailed {
        batch_id: "b1".to_owned(),
        error: Arc::new(down().into()),
    });
    assert_eq!(batched.to_string(), "batch b1 failed: card network down");

    let batched = anyhow_error(Error::BatchFailed {
        batch_id: "b1".to_owned(),
        error: Arc::new(down().into()),
    });
    assert_eq!(batched.to_string(), "batch b1 failed: card network down");
}

#[tokio::test]
async fn a_refusal_keeps_its_message() -> anyhow::Result<()> {
    let limit = RateController::builder(1).build()?;
    limit.close(Shutdown::Drain);
    let refused = limit.run(async { Ok::<(), BoxError>(()) }).await;
    assert_eq!(
        refused.map_err(boxed_error).unwrap_err().to_string(),
        "closed: no new work is accepted"
    );
    Ok(())
}
```

After this the library's outcome is only text, so match on it first where you
need the variant. A boxed error that went through retries comes out as the last
attempt's error alone, without the attempt count; with `anyhow` the count is
kept as context. A batch's error is shared by all its callers, so it comes out
as text: match `BatchFailed` yourself to keep the `Arc`.

## Shed load early

Both queries are advisory: they reserve nothing, never block, and may be stale
the moment they return ([D-113](../../decisions.md#d-113-admission-estimation-is-advisory-and-never-reserves-capacity)).

```rust
use limitful::{EstimateBasis, JobOptions, ThroughputController};
use std::time::Duration;

/// Returns `Some(seconds)` for a `Retry-After` header when the request should be shed.
pub fn retry_after(pace: &ThroughputController, client_timeout: Duration) -> Option<u64> {
    let options = JobOptions::new();
    if pace.can_start_now(&options) {
        return None;
    }
    match pace.estimated_start_at(&options) {
        // ThroughputController computes eligibility from its schedule.
        Some(estimate)
            if estimate.basis == EstimateBasis::Computed
                && estimate.starts_in() > client_timeout =>
        {
            // Round up: a 2.1 s wait is "Retry-After: 3", never 2.
            let wait = estimate.starts_in();
            Some(
                wait.as_secs()
                    .saturating_add(u64::from(wait.subsec_nanos() != 0))
                    .max(1),
            )
        }
        // No honest estimate (None) or a statistical one: let the request queue.
        _ => None,
    }
}
```

`estimated_start_at` never returns a made-up number
([D-114](../../decisions.md#d-114-estimatedstartat-is-best-effort-and-may-be-absent)).
It returns `None` when:

- the controller refuses the `cost`, the queue is full under
  `Overflow::Reject`, the queue and the waiting room are both full under
  `Overflow::Wait`, or the controller is closing or closed;
- a `RateController` has no free slot, or has jobs queued: a slot frees when
  work ends, which nobody can compute. With a free slot and an empty queue it
  answers `Computed` with a zero wait;
- only `adjust_quota` can raise a quota's balance far enough for the work
  ahead, as with `Quota::Manual`;
- the `global_concurrency` ceiling of a dynamic group controller has no room.

`can_start_now` is `false` for options that submission would refuse: a
`deadline` that has passed, a token that has fired, or a job that needs a timer
where nothing can time it (then there is no estimate either). `estimated_start_at`
does not look at the deadline, so it still reports a start that lies after it;
that is what lets you tell a client how long to wait.

## Snapshots and events

```rust
use limitful::{ControllerEvent, JobOutcome, RateController};

pub fn report(limit: &RateController) {
    let s = limit.snapshot(); // an owned value: no lock is held while you read it
    println!(
        "{:?}: {}/{} in flight, {} queued, {} waiting for queue room, {} rejected so far",
        s.state,
        s.in_flight,
        s.effective_concurrency,
        s.queued,
        s.waiting_for_queue,
        s.totals.rejected
    );

    // Listeners run synchronously after each transition; keep them cheap.
    limit
        .subscribe(|event| match event {
            ControllerEvent::JobFinished {
                outcome: JobOutcome::Failed,
                job_id,
                duration,
                ..
            } => {
                eprintln!("job {job_id} failed after {duration:?}");
            }
            ControllerEvent::JobRejected { reason, .. } => eprintln!("rejected: {reason:?}"),
            _ => {}
        })
        .detach(); // keep listening for the controller's lifetime
}
```

Every controller emits the shared [`ControllerEvent`](./observability.md#controller-events)
enum, so one listener (or one adapter crate) works for all of them.

## Lifecycle and shutdown

```rust
use limitful::{RateController, Shutdown};
use std::time::Duration;

pub async fn on_sigterm(limit: RateController) {
    limit.close(Shutdown::Drain); // new work fails with Error::Closed from now on
    match tokio::time::timeout(Duration::from_secs(25), limit.closed()).await {
        Ok(()) => println!("drained"),
        Err(_) => eprintln!("still running after 25 s; exiting anyway"),
    }
}
```

| Mode | Queued jobs | Running jobs |
| --- | --- | --- |
| `Shutdown::Drain` | Still start, under normal admission. With a grace period, those still queued when it ends are cancelled | Finish. With a grace period, those still running when it ends are dropped |
| `Shutdown::CancelPending` | Resolve `Err(Cancelled { stage: Queued })` at once | Get the grace period, then are dropped with `Err(Cancelled { stage: Executing })`. With no period they are dropped at once |

The grace period is a builder option, on `RateController`,
`ThroughputController` and both kinds of group policy
([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
[RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)):

```rust
use limitful::{ConfigError, RateController};
use std::time::Duration;

pub fn payments_limit() -> Result<RateController, ConfigError> {
    RateController::builder(8)
        .graceful_shutdown_period(Duration::from_secs(20)) // running work gets this long at shutdown
        .build()
}
```

It has no default, and zero is a `ConfigError::Invalid`. It counts from the
first `close` call. Work that finishes within the period returns its own result.
With no period, `Drain` waits for the work without a limit.
A dropped job's event carries `CancelCause::Shutdown`.

`closed()` times the shutdown too, of every group for a
`DynamicGroupController`, so queued jobs on a runtime that nobody drives are
cancelled when the period ends, whoever called `close`. A stage timeout or a
deadline that is due before the period ends is applied when it is due.
Running work on such a runtime cannot be dropped until it is polled again, and
`closed()` waits for it.

**The creator closes; borrowers never do.** Every clone can call `close`,
because a handle is one `Clone` type, so this is a convention, the same one
`tokio_util::task::TaskTracker` and `Semaphore::close` rely on: the code that
built the controller (usually `main` or the service's startup) owns shutdown,
and code that receives a handle only submits work. Keep `close` out of request
handlers and libraries.

`closed()` resolves once shutdown has finished **and** every listener has been
called for every event up to the `Closed` state change, so code that returns
after it has seen every outcome
([observability.md](./observability.md#delivery-guarantees)).

`close` is synchronous. From the first call every new submission fails with
`Error::Closed` — the terminal shutdown refusal of INV-10, not a task failure
and not worth retrying on this controller. Callers waiting for queue room when
`close` is called get `Error::Closed` too.

A drain may escalate, never relax
([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
Calling `close(Shutdown::CancelPending)` while a drain is in progress cancels
every job still queued at once — each resolves
`Err(Cancelled { stage: Queued })` and is announced as cancelled by shutdown.
Running jobs are dropped when the grace period that began with the drain ends,
or at once if there is none. `close(Shutdown::Drain)` after `CancelPending` changes nothing, and
repeating a mode is harmless. Use it when the drain is taking too long:

```rust
use limitful::{RateController, Shutdown};
use std::time::Duration;

pub async fn on_sigterm_with_deadline(limit: RateController) {
    limit.close(Shutdown::Drain); // queued jobs still start
    if tokio::time::timeout(Duration::from_secs(20), limit.closed())
        .await
        .is_err()
    {
        // Give up on the backlog. Running jobs get the rest of the grace period,
        // or are dropped now if there is none.
        limit.close(Shutdown::CancelPending);
        limit.closed().await;
    }
}
```

### Process signals

Limitful never listens for process signals: the application decides what each
one means and calls `close` itself. A sound default:

| Signal | Meaning | Do |
| --- | --- | --- |
| `SIGTERM` | A deploy or a stop | `close(Shutdown::Drain)`, with a `graceful_shutdown_period` on the builder so that the drain ends before the platform kills the process |
| `SIGINT` (Ctrl+C) | A person wants out | `close(Shutdown::Drain)`; once a drain runs, after a first press or after `SIGTERM`, `close(Shutdown::CancelPending)` |
| `SIGABRT` | The process is aborting | Nothing: it cannot be relied on to run your code |

```rust
use limitful::{RateController, Shutdown};
use std::time::Duration;
use tokio::task::JoinSet;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limit = RateController::builder(16)
        .graceful_shutdown_period(Duration::from_secs(20))
        .build()?;
    // Your own tasks, which do their work through `limit`.
    let mut tasks = JoinSet::new();
    let shared = limit.clone();
    tasks.spawn(async move {
        let answer = shared.run(async { Ok::<_, std::io::Error>(()) }).await;
        // .. store or send the answer ..
    });
    stop_on_signal(&limit).await?;
    limit.closed().await;
    // `closed` waits for the jobs, not for what your code does with their answers.
    while tasks.join_next().await.is_some() {}
    Ok(())
}

#[cfg(unix)]
async fn stop_on_signal(limit: &RateController) -> std::io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    tokio::select! {
        _ = terminate.recv() => {}
        _ = interrupt.recv() => {}
    }
    // Queued and running jobs complete, within the grace period.
    limit.close(Shutdown::Drain);
    tokio::select! {
        () = limit.closed() => {}
        // Ctrl+C during the drain: give up on the queue.
        _ = interrupt.recv() => limit.close(Shutdown::CancelPending),
    }
    Ok(())
}

#[cfg(not(unix))]
async fn stop_on_signal(limit: &RateController) -> std::io::Result<()> {
    tokio::signal::ctrl_c().await?;
    limit.close(Shutdown::Drain);
    tokio::select! {
        () = limit.closed() => {}
        // A second Ctrl+C: give up on the queue.
        pressed = tokio::signal::ctrl_c() => {
            pressed?;
            limit.close(Shutdown::CancelPending);
        }
    }
    Ok(())
}
```

The grace period belongs to the controller, not to a signal, so it bounds
every shutdown. After the second Ctrl+C the queue is cancelled at once, and
running work still gets what is left of the period; build the controller
without a period if the second press should stop running work at once.

Shutdown belongs to the whole controller. A group handle
(`tenants.group(key)`) has no `close`: whether one group
can drain on its own is an open portable question
([grouped-rate-controller spec](../../utilities/grouped-rate-controller.md#open-items)).
A group handle's `snapshot()` reports that group only; `close` and events live
on the owning controller. There is no
async `Drop`: when the last handle drops, nothing is left to drain because
every queued or running job holds a handle ([RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)).

## Compose two controllers

Nesting is composition, and the nesting order is the admission order. Each
layer adds one `Error` level; `Error::flatten` removes it, and the inner error
wins. A whole-batch failure whose own error is an `Error` (a batch function
that called a controller) flattens to the same cause for every caller of the
batch. The one exception is your own `E` held by value inside it, which cannot
be copied: the last caller to hold the batch error gets it, and a caller that
flattens earlier gets a `ContractViolation` naming the batch. Match
`BatchFailed` before flattening when you need that cause.

```rust
use limitful::{ConfigError, Error, RateController, ThroughputController, ThroughputStrategy};
use std::time::Duration;

pub struct Vendor {
    pace: ThroughputController, // 100 starts per second
    slots: RateController,      // and never more than 32 in flight
}

impl Vendor {
    pub fn new() -> Result<Self, ConfigError> {
        Ok(Self {
            pace: ThroughputController::builder(
                100,
                Duration::from_secs(1),
                ThroughputStrategy::SlidingWindow,
            )
            .max_queued(1_000)
            .build()?,
            slots: RateController::builder(32).max_queued(1_000).build()?,
        })
    }

    pub async fn call(&self, api: &Api, sku: &str) -> Result<Price, Error<ApiError>> {
        // Throughput outside: no concurrency slot is held while waiting for time permission.
        self.pace
            .run(self.slots.run(api.price(sku)))
            .await
            .map_err(Error::flatten)
    }
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Price;
#[derive(Debug, thiserror::Error)]
#[error("vendor API error")]
pub struct ApiError;
impl Api {
    async fn price(&self, sku: &str) -> Result<Price, ApiError> {
        todo!()
    }
}
```

The inner queue can still delay the actual start after a credit is spent;
reversing the order holds a slot while waiting for credit. Exact atomic
enforcement of both gates would need a composite admission protocol that the
spec has not defined ([throughput-controller.md](../../utilities/throughput-controller.md#unresolved-design-questions),
question 22). Retry always goes outside both
([retry-decorator.md](./retry-decorator.md#composition)).

## Generic code: the `Controller` trait

`limitful::Controller` is a sealed trait implemented by `RateController`,
`ThroughputController`, and `DynamicGroup<K>`. Ordinary calls do
not need it (the methods are also inherent); write generic code against it.

```rust
use limitful::{Controller, Error};

pub async fn warm_cache<C: Controller>(limit: &C, cache: &Cache, keys: &[String]) -> usize {
    let loads = keys.iter().map(|key| limit.run(cache.warm(key)));
    let results: Vec<Result<(), Error<CacheError>>> = futures::future::join_all(loads).await;
    results.iter().filter(|r| r.is_ok()).count()
}

// --- application types assumed by this example ---
pub struct Cache;
#[derive(Debug, thiserror::Error)]
#[error("cache error")]
pub struct CacheError;
impl Cache {
    async fn warm(&self, key: &str) -> Result<(), CacheError> {
        todo!()
    }
}
```

The trait is not `dyn`-compatible (its methods are generic); store concrete
handles ([RS-018](./decisions.md#rs-018-is-the-shared-controller-contract-a-rust-trait)).

## Cancel safety

| Future | Dropped while… | Effect |
| --- | --- | --- |
| `Run<F>` | waiting for room or queued | Removed; never runs (INV-7); `JobFinished { outcome: Cancelled { .. } }` event |
| `Run<F>` | executing | Your future is dropped at its current `.await` and never polled again; slot released. Effects it already started elsewhere are not undone |
| `JobHandle<T, E>` | any stage | Detached; the job continues and is reported through events |
| `CoalescedCall<T, E>` | any stage | This caller detaches. The last caller to leave cancels the shared job: removed at once if it has not started. Running work is dropped, and its slot freed, when the runtime of the call that started it next runs the job's task |
| `closed()` | — | Nothing; shutdown continues |

**A `run` future that exists holds its place, polled or not.** Running work
keeps its slot until its future is dropped, and no timeout frees it earlier:
an `execution_timeout` stops work by dropping it at the future's next poll. So
a future you stopped polling, such as the losing branch of a `select!` over a
pinned future, must be dropped before you ask the same controller again. On a
controller with one slot the second call below would otherwise wait for ever.
When the first job should finish on its own, `spawn` it instead.

```rust
use limitful::{Error, RateController};
use std::time::Duration;

pub async fn report(limit: &RateController, source: &Source) -> Result<Report, Error<SourceError>> {
    let mut full = Box::pin(limit.run(source.full_report()));
    tokio::select! {
        report = &mut full => report,
        () = tokio::time::sleep(Duration::from_secs(2)) => {
            // `full` is no longer polled, but it exists: its job keeps the slot.
            drop(full);
            limit.run(source.summary()).await
        }
    }
}

// --- application types assumed by this example ---
pub struct Source;
pub struct Report;
#[derive(Debug, thiserror::Error)]
#[error("source error")]
pub struct SourceError;
impl Source {
    async fn full_report(&self) -> Result<Report, SourceError> {
        todo!()
    }
    async fn summary(&self) -> Result<Report, SourceError> {
        todo!()
    }
}
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Why |
| --- | --- | --- | --- | --- |
| Entry point | `wrap` only | `RunAsync` on controller or wrapper | `run(future)`; `wrap` is an adapter | Futures are lazy ([RS-001](./decisions.md#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters)) |
| Shared budget | One controller | `RateLimiter` | One `Clone` handle | [RS-002](./decisions.md#rs-002-one-controller-handle-or-a-controller-plus-a-shared-limiter) |
| Input | One readonly object | One reference type | Captured by the future; `wrap` takes one `I` | [RS-003](./decisions.md#rs-003-how-does-work-receive-its-input) |
| Running-job cancellation | Caller settled at once; signal aborted | Caller settled at once; token cancelled | Caller settled at once; work future dropped | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Execution timeout | Caller settled; slot held until the promise settles | Token cancelled | Work future dropped (no further polls); slot released | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Detached work | Not retaining the promise | Not awaiting the task | `spawn` → `JobHandle` (`Send + 'static`) | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Errors | `Outcome` union | `Result<T, LimitfulError>` | `Result<T, Error<E>>`, `Task(E)` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Shutdown timeout | Close signal | `ShutdownTimeout` option | `tokio::time::timeout(d, closed())` | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Shared interface | Structural `Controller` | `ILimitfulController` | Sealed `Controller` trait | [RS-018](./decisions.md#rs-018-is-the-shared-controller-contract-a-rust-trait) |
