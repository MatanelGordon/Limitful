# Limitful

Limitful bounds how much work an async Rust service has in flight and how much
it starts per period, with a bounded queue, a timeout for each stage, typed
errors and events. You hand it a future, and it decides when that future may
run.

## Install

```sh
cargo add limitful
cargo add tokio --features macros,rt-multi-thread,time
```

Limitful runs on tokio 1.49 or newer and needs Rust 1.86 or newer. It has no optional
features.

## Quick start

This example also uses `join_all` from the `futures` crate: `cargo add futures`.

```rust
use limitful::{Error, RateController};

#[tokio::main]
async fn main() -> Result<(), limitful::ConfigError> {
    // At most 8 lookups in flight; up to 100 more wait in a bounded queue.
    let limit = RateController::builder(8).max_queued(100).build()?;

    let lookups = (1..=50).map(|id| limit.run(find_user(id)));
    for result in futures::future::join_all(lookups).await {
        match result {
            Ok(name) => println!("{name}"),
            Err(Error::QueueFull) => eprintln!("busy, try again later"),
            Err(error) => eprintln!("lookup failed: {error}"),
        }
    }
    Ok(())
}

/// Stands for your database or HTTP call.
async fn find_user(id: u32) -> Result<String, std::io::Error> {
    Ok(format!("user {id}"))
}
```

`run` takes the future itself. An `async fn` or an `async` block does nothing
until it is polled, and Limitful polls it only once the job is admitted. The
ninth lookup waits for a slot. Once 8 run and 100 wait, the next one gets
`Error::QueueFull` at once, because a full queue rejects by default. Without
`max_queued` the queue holds 1,024 jobs.

## Which utility do I need?

| You need | Use |
| --- | --- |
| At most N operations in flight (database connections, an API's concurrency limit) | [`RateController`] |
| At most N starts per period (100 requests per second) | [`ThroughputController`] |
| A limit per runtime key (tenant, API key, IP) | [`DynamicGroupController`] |
| A limit per known class (plan tier, endpoint family) | [`DynamicGroupController`] keyed by an enum |
| Identical concurrent calls answered by one call | [`wrap(f).share_job_by(key)`][shared calls] |
| Many callers' items turned into one bulk call | [`AsyncAccumulator`], with [`weigh_by`] to close batches by tokens or bytes |
| Retry with backoff, without holding a slot while waiting | [`Retry`] |
| One operation over many inputs, bounded | `stream::iter(items).map(\|x\| limit.run(work(x))).buffer_unordered(n)`, from `futures` |
| A tower `Layer` for axum, tonic or hyper | the [`limitful-tower`] crate |
| Events as `tracing` events, `metrics` or OpenTelemetry instruments | the [`limitful-telemetry`] and [`limitful-opentelemetry`] crates |

A throughput limit is not a concurrency limit: at 100 starts per second, calls
that take ten seconds pile up to about 1,000 in flight. Nest both controllers
when you need both.

## Examples

### `RateController`: at most N in flight

```rust
use limitful::{JobOptions, Overflow, RateController, StartDeadline};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let limit = RateController::builder(16)
        .name("reports")
        .max_queued(500)
        .overflow(Overflow::Wait { max_waiting: 50 }) // callers wait for queue room, bounded
        .queue_wait_timeout(Duration::from_secs(2))
        .execution_timeout(Duration::from_secs(10))
        .build()?;

    // The work runs in this task, so it may borrow.
    let title = String::from("Q3");
    let options = JobOptions::new()
        .priority(5) // a higher number starts first
        .deadline(StartDeadline::within(Duration::from_millis(500)));
    let report = limit
        .run_with(options, async {
            Ok::<_, std::io::Error>(format!("report {title}"))
        })
        .await?;
    assert_eq!(report, "report Q3");
    Ok(())
}
```

### `ThroughputController`: at most N starts per period

```rust
use limitful::{Error, JobOptions, RateController, ThroughputController, ThroughputStrategy};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 100 credits in any span of one second. A job spends 1 unless it says otherwise.
    let strategy = ThroughputStrategy::SlidingWindow;
    let pace = ThroughputController::builder(100, Duration::from_secs(1), strategy)
        .max_queued(1_000)
        .build()?;

    pace.run(send("ping")).await?;
    // A bulk call that counts as 10 requests.
    pace.run_with(JobOptions::new().cost(10), send("bulk"))
        .await?;
    assert_eq!(pace.snapshot().credits_available, 89);

    // Both limits: throughput outside, so no slot is held while waiting for credits.
    let slots = RateController::builder(32).build()?;
    let sent = pace
        .run(slots.run(send("both")))
        .await
        .map_err(Error::flatten)?;
    assert_eq!(sent, 4);
    Ok(())
}

/// Stands for a call to a rate-limited API.
async fn send(message: &str) -> Result<usize, std::io::Error> {
    Ok(message.len())
}
```

The strategy has no default: `FixedWindow`, `SlidingWindow` and
`token_bucket(capacity, start)` allow different bursts, so pick the one that
matches the limit you must respect.

### Shared calls: identical concurrent calls, one job

```rust
use limitful::RateController;
use std::sync::atomic::{AtomicU32, Ordering};

static QUERIES: AtomicU32 = AtomicU32::new(0);

// One thread, so the second call is certain to arrive while the first job runs.
#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), limitful::ConfigError> {
    let limit = RateController::builder(4).build()?;
    // Build it once and keep it: calls meet only through the same wrapper.
    let settings = limit
        .wrap(|tenant: u32| async move {
            QUERIES.fetch_add(1, Ordering::Relaxed);
            tokio::task::yield_now().await; // stands for the database round trip
            Ok::<_, std::io::Error>(format!("settings of tenant {tenant}"))
        })
        .name("load-settings")
        .share_job_by(|tenant| tenant.to_string());

    // Two concurrent calls for tenant 7 run the query once and get the same answer.
    let (a, b) = tokio::join!(settings.call(7), settings.call(7));
    assert_eq!(a.ok(), b.ok());
    assert_eq!(QUERIES.load(Ordering::Relaxed), 1);
    Ok(())
}
```

Nothing is cached: a call made after the job has ended starts a new one. A
failure reaches every caller as `Error::Task(Arc<E>)`, so your error type need
not be `Clone`.

### `Retry`: try again without holding a slot

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

#[tokio::main]
async fn main() -> Result<(), limitful::ConfigError> {
    let limit = RateController::builder(4).build()?;
    let calls = AtomicU32::new(0);

    // Three attempts in total, 10 ms apart. Retry goes outside the controller:
    // every attempt is admitted again, and no slot is held during a wait.
    let retry = Retry::with_delay(Duration::from_millis(10))
        .attempts(3)
        .classify(|error| match error {
            // Repeat your own failure and a full queue. Anything else ends the call.
            Error::Task(_) | Error::QueueFull => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError,
        });

    let answer = retry
        .run(|| {
            limit.run(async {
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 | 1 => Err("unavailable"),
                    _ => Ok("done"),
                }
            })
        })
        .await;
    assert_eq!(answer, Ok("done"));
    assert_eq!(calls.load(Ordering::Relaxed), 3);
    Ok(())
}
```

By default only your own failure, `Error::Task`, is repeated. A cancellation
is never retried. When no attempt is left, the result is
`Error::RetryExhausted` with the error of every attempt in `errors`, oldest
first. Its `ended_by` is `Some` when a deadline or a closed controller ended
the retrying early.

### `DynamicGroupController`: a limit per tenant

```rust
use limitful::{DynamicGroupController, GroupPolicy};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Each tenant gets 8 jobs in flight and a queue of 100.
    let tenants =
        DynamicGroupController::builder(|_tenant: &u64| GroupPolicy::rate(8).max_queued(100))
            .idle_time_to_live(Duration::from_secs(600)) // an unused group is removed
            .max_active_groups(5_000) // a new tenant beyond this is refused
            .global_concurrency(200) // all tenants together
            .build()?;

    let (first, second) = tokio::join!(
        tenants.run(42, async { Ok::<_, std::io::Error>("tenant 42") }),
        tenants.run(7, async { Ok::<_, std::io::Error>("tenant 7") }),
    );
    assert_eq!((first?, second?), ("tenant 42", "tenant 7"));
    assert_eq!(tenants.snapshot().active_groups, 2);
    Ok(())
}
```

The key is any value that is `Clone + Eq + Hash + Display`. A group with queued
or running work is never removed.

### `AsyncAccumulator`: many callers, one batch call

```rust
use limitful::{AsyncAccumulator, Batch};
use std::{
    convert::Infallible,
    sync::atomic::{AtomicU32, Ordering},
    time::Duration,
};

static BATCHES: AtomicU32 = AtomicU32::new(0);

/// One call for a whole batch: one result per input, in the same order.
async fn lengths(words: Batch<String>) -> Result<Vec<Result<usize, Infallible>>, Infallible> {
    BATCHES.fetch_add(1, Ordering::Relaxed);
    Ok(words.iter().map(|word| Ok(word.len())).collect())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let length_of = AsyncAccumulator::builder(lengths)
        .max_batch_size(100)
        .accumulation_interval(Duration::from_millis(5))
        .build()?;

    // Each caller submits one item and gets its own result.
    let (one, three) = tokio::join!(
        length_of.submit(String::from("one")),
        length_of.submit(String::from("three")),
    );
    assert_eq!((one?, three?), (3, 5));
    assert_eq!(BATCHES.load(Ordering::Relaxed), 1);
    Ok(())
}
```

### `weigh_by`: batches under a weight budget

```rust
use limitful::{AsyncAccumulator, Batch, Error, OverMaxPolicy};
use std::{convert::Infallible, time::Duration};

/// Stands for an API that takes at most 16 bytes of text per request.
async fn upload(texts: Batch<String>) -> Result<Vec<Result<u32, Infallible>>, Infallible> {
    let batch_weight = texts.total_weight().unwrap_or(0);
    Ok(texts.iter().map(|_| Ok(batch_weight)).collect())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uploader = AsyncAccumulator::builder(upload)
        .weigh_by(
            |text: &String| u32::try_from(text.len()).unwrap_or(u32::MAX),
            16,                    // the most one batch may weigh
            OverMaxPolicy::Reject, // a text heavier than that is refused
        )
        .accumulation_interval(Duration::from_millis(5))
        .build()?;

    // 12 + 12 bytes do not fit in one batch of 16, so each text gets its own.
    let (first, second) = tokio::join!(
        uploader.submit(String::from("twelve bytes")),
        uploader.submit(String::from("twelve more.")),
    );
    assert_eq!((first?, second?), (12, 12));

    let too_heavy = uploader.submit("x".repeat(17)).await;
    assert!(matches!(too_heavy, Err(Error::InvalidJobOptions { .. })));
    Ok(())
}
```

### Names, duplicates and detached jobs

```rust
use limitful::{Error, RateController};

#[tokio::main]
async fn main() -> Result<(), limitful::ConfigError> {
    let limit = RateController::builder(1).build()?;

    // `wrap` binds a function to the controller's budget and names it in events.
    let send_invoice = limit
        .wrap(|order: u64| async move { Ok::<_, std::io::Error>(order) })
        .name("send-invoice")
        .deduplicate_by(|order| order.to_string());

    // `spawn` runs a job as a tokio task: it finishes even if nobody waits for it.
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let busy = limit.spawn(async move { held.await });

    // The one slot is taken, so order 7 waits in the queue. A second call for
    // the same order is refused while the first is still queued.
    let first = send_invoice.spawn(7);
    let twin = send_invoice.call(7).await;
    assert!(matches!(twin, Err(Error::AlreadyQueued { .. })));

    let _ = release.send(());
    assert!(busy.await.is_ok());
    assert_eq!(first.await.ok(), Some(7));
    Ok(())
}
```

### Events, snapshots and shutdown

```rust
use limitful::{ControllerEvent, ControllerState, JobOutcome, RateController, Shutdown};
use std::sync::atomic::{AtomicU32, Ordering};

static FAILED: AtomicU32 = AtomicU32::new(0);

#[tokio::main]
async fn main() -> Result<(), limitful::ConfigError> {
    let limit = RateController::builder(2)
        .name("mailer")
        // Listeners run synchronously after each change. Keep them cheap.
        .on_event(|event| {
            if let ControllerEvent::JobFinished { outcome, .. } = event {
                if *outcome == JobOutcome::Failed {
                    FAILED.fetch_add(1, Ordering::Relaxed);
                }
            }
        })
        .build()?;

    let sent = limit.run(async { Err::<(), _>("mailbox full") }).await;
    assert_eq!(sent, Err(limitful::Error::Task("mailbox full")));
    assert_eq!(FAILED.load(Ordering::Relaxed), 1);

    // A snapshot is a value: it holds no lock and never changes.
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued, now.totals.rejected), (0, 0, 0));

    // Stop accepting work, finish what was accepted, and wait for it.
    limit.close(Shutdown::Drain);
    limit.closed().await;
    assert_eq!(limit.snapshot().state, ControllerState::Closed);
    Ok(())
}
```

`Shutdown::CancelPending` cancels queued jobs instead of running them.
`graceful_shutdown_period(d)` on a builder bounds how long running work may
take once shutdown has begun.

### Testing with a clock you control

```rust
use limitful::{Error, ManualClock, RateController, TimeoutStage};
use std::{convert::Infallible, time::Duration};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), limitful::ConfigError> {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .queue_wait_timeout(Duration::from_secs(30))
        .clock(clock.clone())
        .build()?;

    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let running = limit.spawn(async move { held.await }); // takes the one slot
    let queued = limit.spawn(async { Ok::<_, Infallible>(()) });

    clock.advance(Duration::from_secs(30)).await; // no real waiting
    let stage = TimeoutStage::QueueWait;
    assert_eq!(queued.await, Err(Error::TimedOut { stage }));

    let _ = release.send(());
    assert!(running.await.is_ok());
    Ok(())
}
```

Without a clock of your own, timers follow tokio time, so
`#[tokio::test(start_paused = true)]` makes every timeout virtual.

## Runtime model

- **Work runs inline.** `run` polls your future in the task that awaits it. It
  needs neither `Send` nor `'static`, and it may borrow. Limitful decides when
  the future is polled for the first time.
- **A cancel drops the work.** A fired `JobOptions::cancellation(token)`,
  `JobHandle::cancel()` and dropping a `run` future all do the same: a queued
  job is removed and never runs; running work is dropped at its current
  `.await`, and its slot is released. An `execution_timeout` stops work the same
  way. What the work already handed elsewhere (a spawned task, a request that
  was sent) can still complete.
- **`spawn` to detach.** `spawn` runs the job as a tokio task, so the work must
  be `Send + 'static`. Dropping its `JobHandle` does not cancel the job, so
  this is how work finishes after its caller has left.
- **Timers follow tokio time.** Timeouts, deadlines and throughput periods use
  tokio's clock unless you pass a `Clock`. A late timer delays a start; it
  never starts a job early.
- **Nothing runs before first use.** A builder spawns nothing and needs no
  runtime.

## Errors

Every outcome is a `Result<T, limitful::Error<E>>`, where `E` is your own error
type. It arrives unchanged in `Error::Task(E)`. The other variants say what
Limitful did: `QueueFull`, `TimedOut { stage }`, `Cancelled { stage }`,
`Closed` and so on. `Error::is_rejection()` is true when the job was refused at
admission, so its work never started. `Error<E>` implements
`std::error::Error` when `E` does, so `?` converts it into `anyhow::Error` or
`Box<dyn Error>`. A boxed error or `anyhow::Error` as `E` does not, and needs a
short conversion function of your own before the `?`;
[the controller guide](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/controller.md#when-your-error-is-boxed-or-anyhowerror)
has one for each that keeps your error. A mistake in a builder is a separate
`ConfigError`, returned by `build()`.

## Minimum supported Rust version

Rust 1.86 (edition 2024). CI checks the crate on that version.

## Documentation

- [API reference on docs.rs](https://docs.rs/limitful)
- [Limitful for Rust](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/README.md):
  the guide, with one page per utility
- [Controllers](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/controller.md):
  `run`, `wrap`, `spawn`, job options, cancellation, errors and shutdown
- [Integrations](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/integrations.md):
  axum, tonic, tower, streams, connection pools
- [Testing](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/testing.md):
  paused time, `ManualClock`, gates instead of sleeps
- [Specification](https://github.com/MatanelGordon/Limitful/blob/master/docs/README.md):
  the behavior every Limitful binding shares

## License

MIT.

[`RateController`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/rate-controller.md
[`ThroughputController`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/throughput-controller.md
[`DynamicGroupController`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/dynamic-group-controller.md
[shared calls]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/controller.md#coalesce-concurrent-identical-calls
[`AsyncAccumulator`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/async-accumulator.md
[`weigh_by`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/weighted-async-accumulator.md
[`Retry`]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/retry-decorator.md
[`limitful-tower`]: https://crates.io/crates/limitful-tower
[`limitful-telemetry`]: https://crates.io/crates/limitful-telemetry
[`limitful-opentelemetry`]: https://crates.io/crates/limitful-opentelemetry
