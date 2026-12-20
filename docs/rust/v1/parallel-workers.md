# ParallelWorkers

Run one async function over and over on several tokio tasks at once, with a
worker count that can follow load. Use it for queue consumers, outbox relays,
pollers, and other recurring background loops. Rust keeps this utility because
a multi-threaded tokio runtime really runs the workers in parallel
([RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers); TypeScript
omits it, [D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
Semantics: [ParallelWorkers spec](../../utilities/parallel-workers.md).

## Quick start

```rust
use limitful::{ParallelWorkers, WorkerContext};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let outbox = Outbox::connect().await?;
    let workers = ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let outbox = outbox.clone();
        async move { outbox.relay_next().await } // called again as soon as it returns
    })
    .max_workers(8) // required; with no sampler, all 8 run
    .spawn()?;

    tokio::signal::ctrl_c().await?;
    workers.close(); // each worker finishes its current call, then stops
    workers.closed().await;
    Ok(())
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Outbox;
#[derive(Debug, thiserror::Error)]
#[error("relay failed")]
pub struct RelayError;
impl Outbox {
    async fn connect() -> anyhow::Result<Self> {
        todo!()
    }
    async fn relay_next(&self) -> Result<(), RelayError> {
        todo!()
    }
}
```

## How it behaves

- Each worker is a tokio task that calls `work(ctx)` in a loop. The function
  owns its own pacing and input: `ParallelWorkers` has no queue and no
  per-item results.
- `max_workers` is a required named option: `.spawn()` without it returns
  `ConfigError::Missing { option: "max_workers" }`. It is never inferred from
  the CPU count ([D-173](../../decisions.md#d-173-parallelworkers-requires-an-explicit-maximum-worker-count),
  [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated)).
- A failed invocation is reported as `WorkerEvent::InvocationFailed` with the
  error itself (`E: std::error::Error`), a panicking one as
  `InvocationPanicked` with the panic message; either way the worker keeps
  looping. A worker loop never dies from a work failure
  ([D-176](../../decisions.md#d-176-parallelworkers-does-not-model-worker-loop-failure), INV-12).
- With a `sampler`, the count moves toward the sampled value by at most
  `max_scaling_delta` per sample, clamped to `min_workers..=max_workers`. An
  absent sample (`None`) holds the count
  ([D-183](../../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)),
  so read a [`Probe`](./probe.md) with `snapshot().fresh_value()`: a stale
  reading becomes `None` and holds, instead of steering the pool. Without a
  sampler, `max_workers` workers run. This is the same seam as
  `RateController`'s [`concurrency_sampler`](./rate-controller.md#back-off-concurrency-when-replicas-lag).
- **One capacity seam per pool.** `sampler` and `adaptive` both decide the
  desired count, so setting both makes `.spawn()` return
  `ConfigError::Invalid` instead of picking a silent winner.
- The pool starts at its initial count — the startup sample's value with
  `StartupSampling::Immediate`, otherwise `max_workers` until the first sample
  — and applying that initial count emits no `WorkerCountChanged`; each started
  worker emits `WorkerStarted`. Every later change emits one
  `WorkerCountChanged`, after it is committed.
- Scaling down never interrupts a call: a retiring worker stops looping,
  finishes its current invocation, and dies. A dead worker is never revived;
  capacity returns as a fresh worker (INV-8).
- `.spawn()` starts the tasks, so it must be called inside a tokio runtime
  ([RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated)).
  On a `current_thread` runtime the workers interleave instead of running in
  parallel.
- The handle is a cheap `Clone`, and the pool's tasks never hold one. When the
  **last** handle drops, the pool closes exactly as if `close()` were called:
  no new invocation starts and each current call finishes
  ([RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)).
  Keep the handle in your application state, and never capture it inside the
  work function — that would keep the pool alive until an explicit `close()`.

## Recipes

### Scale queue consumers with the backlog

```rust
use limitful::{ParallelWorkers, Probe, WorkerContext};
use std::time::Duration;

pub fn consumers(
    queue: Queue,
    backlog: Probe<u64>,
) -> Result<ParallelWorkers, limitful::ConfigError> {
    ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let queue = queue.clone();
        async move { queue.process_one().await }
    })
    .name("order-consumers")
    .max_workers(32)
    .min_workers(2)
    // ~1 worker per 100 queued. A stale or missing reading is `None`: the count holds (D-183).
    .sampler(move |_s| {
        let depth = *backlog.snapshot().fresh_value()?;
        Some(usize::try_from(depth / 100).unwrap_or(usize::MAX)) // clamped to max_workers anyway
    })
    .sample_interval(Duration::from_secs(5))
    .max_scaling_delta(4)
    .spawn()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Queue;
#[derive(Debug, thiserror::Error)]
#[error("consumer error")]
pub struct ConsumeError;
impl Queue {
    async fn process_one(&self) -> Result<(), ConsumeError> {
        todo!()
    }
}
```

The sampler is synchronous; the remote backlog read lives in a
[`Probe`](./probe.md), so sampling never blocks or overlaps. It reads
`fresh_value()`, not `current()`: `current()` keeps returning the last good
reading while the source is down, and a stale backlog must hold the count, not
drive it. The sampler holds a clone of the probe's handle, which keeps the
probe running for as long as the pool exists.

### CPU-bound work: keep the async threads free

```rust
use limitful::{ParallelWorkers, WorkerContext};
use std::{sync::Arc, time::Duration};

const IDLE: Duration = Duration::from_millis(250);

pub fn thumbnailers(jobs: Arc<JobSource>) -> Result<ParallelWorkers, limitful::ConfigError> {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let jobs = jobs.clone();
        async move {
            let Some(image) = jobs.next().await else {
                // Nothing to do: pause, or the pool would call `next()` again at once.
                tokio::time::sleep(IDLE).await;
                return Ok(());
            };
            // The CPU work runs on tokio's blocking pool; the worker just awaits it.
            let thumbnail = tokio::task::spawn_blocking(move || resize(&image))
                .await
                .map_err(ThumbError::Panicked)?;
            jobs.store(thumbnail).await
        }
    })
    .max_workers(cores) // an explicit choice; ParallelWorkers never infers it (D-173)
    .spawn()
}

fn resize(image: &[u8]) -> Vec<u8> {
    // Stand-in for a real image library call.
    image.to_vec()
}

// --- application types assumed by this example ---
pub struct JobSource;
#[derive(Debug, thiserror::Error)]
pub enum ThumbError {
    #[error("resize panicked: {0}")]
    Panicked(tokio::task::JoinError),
    #[error("storage failed")]
    Storage,
}
impl JobSource {
    async fn next(&self) -> Option<Vec<u8>> {
        todo!()
    }
    async fn store(&self, thumbnail: Vec<u8>) -> Result<(), ThumbError> {
        todo!()
    }
}
```

For data-parallel CPU work, rayon fits the same shape: `rayon::spawn` the
computation and await its result on a `tokio::sync::oneshot` inside the work
function. Either way the worker task only awaits, so the async threads stay
free.

### A fixed pool of pollers with their own pacing

```rust
use limitful::{ParallelWorkers, WorkerContext};
use std::time::Duration;

pub fn pollers(feeds: Feeds) -> Result<ParallelWorkers, limitful::ConfigError> {
    ParallelWorkers::builder(move |ctx: WorkerContext| {
        let feeds = feeds.clone();
        async move {
            let polled = feeds.poll_shard(ctx.worker_id()).await;
            // Pace on every path: an early `?` here would skip the sleep and turn a
            // failing feed into a tight loop.
            tokio::time::sleep(Duration::from_secs(30)).await;
            polled // the real outcome; a failure is reported as WorkerEvent::InvocationFailed
        }
    })
    .max_workers(4)
    .spawn()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Feeds;
#[derive(Debug, thiserror::Error)]
#[error("feed error")]
pub struct FeedError;
impl Feeds {
    async fn poll_shard(&self, worker: limitful::WorkerId) -> Result<(), FeedError> {
        todo!()
    }
}
```

A worker draining during that `sleep` still finishes the call — including the
sleep — before it stops. Put long pauses in the next call if fast shutdown
matters.

### Never resizing? A `TaskTracker` loop is enough

If the worker count never changes, plain tokio does the job, and you own the
rules the utility would otherwise keep for you: survive failures inside the
loop, stop at the next iteration boundary, and wait for every worker on
shutdown ([RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers)).

```rust
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub fn start_outbox_relay(outbox: Outbox, stop: CancellationToken) -> TaskTracker {
    let tracker = TaskTracker::new();
    for worker in 0..4 {
        let (outbox, stop) = (outbox.clone(), stop.clone());
        tracker.spawn(async move {
            // Checked between invocations only: a running relay is never cut short.
            while !stop.is_cancelled() {
                if let Err(error) = outbox.relay_next_batch(worker).await {
                    eprintln!("worker {worker}: {error}"); // one failure never ends the loop
                }
            }
        });
    }
    tracker.close(); // no more workers will be added
    tracker
}

pub async fn shut_down(stop: CancellationToken, workers: TaskTracker) {
    stop.cancel(); // each worker finishes its current batch, then exits
    workers.wait().await;
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Outbox;
#[derive(Debug, thiserror::Error)]
#[error("relay failed")]
pub struct RelayError;
impl Outbox {
    async fn relay_next_batch(&self, worker: u32) -> Result<(), RelayError> {
        todo!()
    }
}
```

What this loop does not give you: resizing from a sampler, `min_workers` /
`max_workers` clamping, scaling deltas, worker events, and snapshots.

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `work` | `Fn(WorkerContext) -> Fut` (the one `builder` argument) | **required** | `Fut: Future<Output = Result<(), E>> + Send + 'static`, `E: std::error::Error + Send + Sync + 'static` |
| `max_workers` | `usize` | **required**: `.spawn()` returns `ConfigError::Missing` without it ([D-173](../../decisions.md#d-173-parallelworkers-requires-an-explicit-maximum-worker-count)) | Upper bound; never inferred from CPUs |
| `min_workers` | `usize` | 1 ([D-172](../../decisions.md#d-172-parallelworkers-defaults-to-one-minimum-worker)) | Lower bound |
| `sampler` | `Fn(&SampleContext) -> Option<usize>` | none: `max_workers` fixed | Desired count; `None` holds. Same seam as `RateController::concurrency_sampler`. Exclusive with `adaptive`: both → `ConfigError::Invalid` |
| `sample_interval` | `Duration` | 1 s ([D-174](../../decisions.md#d-174-parallelworkers-defaults-sampling-to-one-second)) | Sampling period |
| `startup_sampling` | `StartupSampling` | `Immediate` ([D-170](../../decisions.md#d-170-parallelworkers-makes-startup-sampling-configurable)) | Or `Deferred` until one interval has passed |
| `max_scaling_delta` | `usize` | 1 ([D-021](../../decisions.md#d-021-worker-count-changes-by-one-per-sample-by-default)) | Largest change per sample |
| Sampler timeout | — | not exposed: samplers are synchronous ([RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers)) | Use a `Probe` for remote reads |
| Replacement backoff | — | not applicable: worker loops never fail ([D-176](../../decisions.md#d-176-parallelworkers-does-not-model-worker-loop-failure)) | — |
| `adaptive` | `AdaptiveCapacityPolicy` | off | Moves the desired count within `min_workers..=max_workers`. Exclusive with `sampler` |
| `clock` | `impl Clock` | `TokioClock` | Sampling timer |
| `synchronization` | `SynchronizationScope` | none | Cross-instance worker allocation |
| `name` | `impl Into<Arc<str>>` | generated | Identity in events |
| `on_event` | `Fn(&WorkerEvent)` | none | Listener from the first event. Runs synchronously on the pool's hot path: keep it cheap |

## Errors and outcomes

There is no caller to receive a per-invocation result, so failures are
events: `InvocationFailed` carries your error (as
`Arc<dyn Error + Send + Sync>`, so `source()` chains survive), and
`InvocationPanicked` carries the panic message when there is one.
Configuration mistakes are `ConfigError` from `.spawn()`: a missing
`max_workers`, `min_workers > max_workers`, or `sampler` together with
`adaptive`.

```rust
use limitful::{ConfigError, ParallelWorkers, WorkerContext, WorkerEvent};

pub fn start(indexer: Indexer) -> Result<ParallelWorkers, String> {
    let workers = ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let indexer = indexer.clone();
        async move { indexer.index_next().await }
    })
    .max_workers(6)
    .min_workers(8) // invalid: more than max_workers
    .on_event(|event| match event {
        WorkerEvent::InvocationFailed {
            worker_id, error, ..
        } => eprintln!("worker {worker_id}: {error} (it keeps looping)"),
        WorkerEvent::InvocationPanicked {
            worker_id, message, ..
        } => eprintln!("worker {worker_id} panicked: {message:?} (it keeps looping)"),
        _ => {}
    })
    .spawn();

    workers.map_err(|error| match error {
        ConfigError::Invalid { option, reason } => format!("bad {option}: {reason}"),
        ConfigError::Missing { option } => format!("{option} is required"),
        other => other.to_string(),
    })
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Indexer;
#[derive(Debug, thiserror::Error)]
#[error("indexing failed")]
pub struct IndexError;
impl Indexer {
    async fn index_next(&self) -> Result<(), IndexError> {
        todo!()
    }
}
```

## Cancellation and deadlines

Workers are never cancelled mid-call — not by scaling down and not by
`close()`. There is no queue, so there is no cancel-pending mode: `close()`
takes no argument. Give the work function its own deadline when a call must
not run forever, and bound shutdown from outside:

```rust
use limitful::{ParallelWorkers, WorkerContext};
use std::time::Duration;

pub async fn run_until_shutdown(
    crawler: Crawler,
    shutdown: tokio_util::sync::CancellationToken,
) -> anyhow::Result<()> {
    let workers = ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let crawler = crawler.clone();
        async move {
            // A per-call deadline is the work function's business.
            match tokio::time::timeout(Duration::from_secs(20), crawler.crawl_next()).await {
                Ok(result) => result,
                Err(_elapsed) => Err(CrawlError::Timeout),
            }
        }
    })
    .max_workers(10)
    .spawn()?;

    shutdown.cancelled().await;
    workers.close();
    if tokio::time::timeout(Duration::from_secs(30), workers.closed())
        .await
        .is_err()
    {
        eprintln!("some workers are still finishing their last call");
    }
    Ok(())
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Crawler;
#[derive(Debug, thiserror::Error)]
pub enum CrawlError {
    #[error("crawl timed out")]
    Timeout,
    #[error("crawl failed")]
    Failed,
}
impl Crawler {
    async fn crawl_next(&self) -> Result<(), CrawlError> {
        todo!()
    }
}
```

## Composition

```rust
use limitful::{Error, ParallelWorkers, RateController, WorkerContext};
use std::time::Duration;

const BACK_OFF: Duration = Duration::from_millis(500);

// Workers that share a downstream budget with request handlers:
// 16 workers may loop, but at most 4 calls reach the search cluster at once.
pub fn reindexers(
    search_limit: RateController,
    search: Search,
) -> Result<ParallelWorkers, limitful::ConfigError> {
    ParallelWorkers::builder(move |_ctx: WorkerContext| {
        let (limit, search) = (search_limit.clone(), search.clone());
        async move {
            let outcome = limit.run(search.reindex_next()).await;
            if let Err(error) = &outcome {
                if matches!(error, Error::QueueFull) {
                    // Refused, not done: count it so a saturated budget is visible.
                    metrics::counter!("reindex.refused").increment(1);
                }
                // Back off on every failure. `run` has already returned, so no slot is
                // held while sleeping, and a full queue cannot become a tight loop.
                tokio::time::sleep(BACK_OFF).await;
            }
            outcome // the real result: a refusal is an InvocationFailed event, not a completed call
        }
    })
    .name("reindexers")
    .max_workers(16)
    .spawn()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Search;
#[derive(Debug, thiserror::Error)]
#[error("search error")]
pub struct SearchError;
impl Search {
    async fn reindex_next(&self) -> Result<(), SearchError> {
        todo!()
    }
}
```

`RateController` does not run on `ParallelWorkers` in Rust: `run` executes
inline, so its "worker count" is an effective concurrency
([rate-controller.md](./rate-controller.md#back-off-concurrency-when-replicas-lag)).

## Observability

```rust
use limitful::{ParallelWorkers, StopReason, WorkerEvent};

pub fn watch(workers: &ParallelWorkers) -> limitful::Subscription {
    workers.subscribe(|event| match event {
        WorkerEvent::WorkerCountChanged {
            from, to, desired, ..
        } => println!("workers {from} -> {to} (want {desired})"),
        WorkerEvent::WorkerStopped {
            worker_id,
            reason: StopReason::ScaledDown,
            ..
        } => println!("worker {worker_id} retired after its last call"),
        WorkerEvent::InvocationPanicked { worker_id, .. } => {
            metrics::counter!("relay.panics").increment(1);
            eprintln!("worker {worker_id} panicked; it keeps looping");
        }
        WorkerEvent::InvocationCompleted { duration, .. } => {
            metrics::histogram!("relay.invocation_seconds").record(duration.as_secs_f64());
        }
        _ => {}
    })
}

pub fn status(workers: &ParallelWorkers) -> String {
    let s = workers.snapshot();
    format!(
        "{}/{} workers ({} busy), {} done, {} failed",
        s.current_workers, s.desired_workers, s.working, s.completed, s.failed
    )
}
```

## Testing

```rust
use limitful::{ParallelWorkers, WorkerContext, WorkerEvent};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{sync::mpsc, time::Instant};

#[tokio::test(start_paused = true)]
async fn scales_up_by_one_per_sample() -> anyhow::Result<()> {
    let t0 = Instant::now();
    let desired = Arc::new(AtomicUsize::new(1));
    let target = desired.clone();
    let (sampled_tx, mut sampled) = mpsc::unbounded_channel();
    let (counts_tx, mut counts) = mpsc::unbounded_channel();
    let workers = ParallelWorkers::builder(|_ctx: WorkerContext| async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        Ok::<_, std::convert::Infallible>(())
    })
    .max_workers(4)
    .sampler(move |_| {
        let wanted = target.load(Ordering::SeqCst);
        sampled_tx.send(wanted).ok(); // a barrier: tells the test which value a sample saw
        Some(wanted)
    })
    .sample_interval(Duration::from_secs(1))
    .on_event(move |event| {
        if let WorkerEvent::WorkerCountChanged { to, .. } = event {
            counts_tx.send(*to).ok();
        }
    })
    .spawn()?;

    // Startup sampling is immediate. Wait until it has seen `desired == 1` before
    // raising the target, so the change cannot race the first sample. The pool
    // starts at that count without a WorkerCountChanged event (§ How it behaves),
    // so the first event below is the first real change.
    assert_eq!(sampled.recv().await, Some(1));
    desired.store(4, Ordering::SeqCst);

    assert_eq!(counts.recv().await, Some(2)); // the sample at t = 1 s moves one step
    assert_eq!(t0.elapsed(), Duration::from_secs(1));
    assert_eq!(counts.recv().await, Some(3)); // and the one at t = 2 s one more
    assert_eq!(t0.elapsed(), Duration::from_secs(2));
    assert_eq!(workers.snapshot().current_workers, 3); // events follow the committed change

    workers.close();
    workers.closed().await;
    Ok(())
}
```

Each wait is on something the pool did — a sample taken, a count changed — not
on a guessed amount of time, so the test cannot pass or fail by scheduling
luck. Paused tokio time still makes the one-second intervals instant.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Availability | Omitted (D-216) | `ParallelWorkers` | `ParallelWorkers` on tokio tasks | [RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers) |
| Start | — | `ParallelWorkers.Start(max, fn)` | `ParallelWorkers::builder(work).max_workers(n).spawn()?` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Failure payloads | — | `WorkerError` | `InvocationFailed { error: Arc<dyn Error> }`, `InvocationPanicked { message }`, `WorkerStopped { reason: StopReason }` | [RS-010](./decisions.md#rs-010-how-are-events-delivered) |
| Sampler | — | Sync or async, with timeout | Sync only; remote values via `Probe` | [RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers) |
| Shutdown | — | Bounded by `ShutdownTimeout`, abandons workers | `close()` + caller-side `timeout(closed())`; never abandons a call | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Last handle dropped | — | — | Closes the pool gracefully (handles are `#[must_use]`) | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| CPU work | Piscina | Thread pool | `spawn_blocking` or rayon inside the work | [RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers) |
