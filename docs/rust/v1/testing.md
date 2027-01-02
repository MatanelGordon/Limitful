# Testing code that uses Limitful

Limitful's own behavior is specified by the shared test matrix
([testing spec](../../testing.md)); this page is about testing **your** code
deterministically: no wall-clock sleeps, no flaky timing, the observed peak
asserted rather than a sample.

## Paused tokio time (the default choice)

Every Limitful timer reads `TokioClock` unless you inject another clock, so
`#[tokio::test(start_paused = true)]` makes queue-wait timeouts, pacing,
accumulation windows, backoff, and probe intervals virtual. When every task is
idle, tokio jumps straight to the next timer.

```rust
use limitful::{ThroughputController, ThroughputStrategy};
use std::{convert::Infallible, time::Duration};
use tokio::time::Instant;

// Case IDs from the shared matrix (docs/testing.md) go in a comment above each
// test of Limitful's own behavior, e.g. `// TC-004` when the implementation lands;
// tests of your application code need none.
#[tokio::test(start_paused = true)]
async fn ten_jobs_at_five_per_second_take_one_virtual_second() -> anyhow::Result<()> {
    let pace =
        ThroughputController::builder(5, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
            .max_queued(100)
            .build()?;
    let start = Instant::now();
    let jobs = (0..10).map(|_| pace.run(async { Ok::<_, Infallible>(()) }));
    for result in futures::future::join_all(jobs).await {
        result?;
    }
    assert_eq!(start.elapsed(), Duration::from_secs(1)); // exact, and the test runs in microseconds
    Ok(())
}
```

`start_paused` needs tokio's `test-util` feature in `[dev-dependencies]` and a
`current_thread` runtime (the `#[tokio::test]` default).

## Step time by hand with `ManualClock`

When a test must stop at an exact instant — one millisecond before a timeout —
inject `ManualClock`. It moves only when you call `advance`, and tokio's
auto-advance does not touch it.

```rust
use limitful::{Error, ManualClock, RateController, TimeoutStage};
use std::{convert::Infallible, time::Duration};

#[tokio::test]
async fn queue_wait_expires_exactly_at_two_seconds() -> anyhow::Result<()> {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .max_queued(10)
        .queue_wait_timeout(Duration::from_secs(2))
        .clock(clock.clone())
        .build()?;

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let first = limit.spawn(async move {
        started.send(()).ok();
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await?; // barrier: `first` holds the only slot

    let mut second = std::pin::pin!(limit.run(async { Ok::<_, Infallible>(()) }));
    assert!(futures::poll!(second.as_mut()).is_pending()); // submitted now: queued, its 2 s timer started

    clock.advance(Duration::from_millis(1_999)).await;
    assert!(futures::poll!(second.as_mut()).is_pending()); // still queued at 1.999 s
    clock.advance(Duration::from_millis(1)).await;
    assert!(matches!(
        second.await,
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait
        })
    ));

    release.send(()).ok();
    first.await?;
    Ok(())
}
```

`advance(..).await` moves the clock, then yields so the tasks it woke can run
before it returns. Submission is explicit: polling the `Run` once submits it,
so the test knows the job is queued before time moves. A `yield_now()` is not
a barrier — tokio does not promise which task runs next.

## Which clock to use

| Situation | Use | Why |
| --- | --- | --- |
| Most tests | `#[tokio::test(start_paused = true)]`, default `TokioClock` | Zero setup; your own `tokio::time::sleep`s are virtual too |
| Assert the state *at* an instant | `ManualClock` | Time never moves unless you move it |
| Code under test sleeps with `tokio::time` *and* you need exact steps | `ManualClock` for Limitful plus `tokio::time::pause()` for your code | Two clocks, both explicit |
| Code that must not depend on tokio's paused clock | `ManualClock` or your own `Clock` | Limitful reads time only through `Clock`, never `std::time::Instant`. v1 still runs on tokio ([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)), and `Clock::now()` returns `tokio::time::Instant` |

Do not expect a `ManualClock`-driven utility to move when tokio auto-advances:
that independence is the point ([RS-015](./decisions.md#rs-015-how-is-time-injected-and-tested)).

## Latches, not sleeps

Hold work open with a latch, wait for a barrier that proves the state you need
(a job *started*, a job *queued*), then assert what Limitful did.

```rust
use limitful::{ControllerEvent, Error, JobOptions, RateController};
use std::{convert::Infallible, sync::Arc};
use tokio::sync::{Notify, mpsc, oneshot};

#[tokio::test(start_paused = true)]
async fn the_third_caller_is_rejected_while_two_are_busy() -> anyhow::Result<()> {
    let (queued_tx, mut queued_rx) = mpsc::unbounded_channel::<String>();
    let limit = RateController::builder(1)
        .max_queued(1)
        .on_event(move |event| {
            if let ControllerEvent::JobQueued { job_id, .. } = event {
                queued_tx.send(job_id.to_string()).ok(); // a JobQueued latch
            }
        })
        .build()?;
    let gate = Arc::new(Notify::new());

    let (started, running) = oneshot::channel::<()>();
    let holder = {
        let gate = gate.clone();
        limit.spawn(async move {
            started.send(()).ok();
            gate.notified().await;
            Ok::<_, Infallible>(())
        })
    };
    running.await?; // barrier 1: the only slot is taken

    let queued = limit.spawn_with(JobOptions::new().id("second"), async {
        Ok::<_, Infallible>(())
    });
    // Barrier 2: "second" is in the queue. `while let` ends if the sender is dropped.
    while let Some(id) = queued_rx.recv().await {
        if id == "second" {
            break;
        }
    }

    assert!(matches!(
        limit.run(async { Ok::<_, Infallible>(()) }).await,
        Err(Error::QueueFull)
    ));
    assert_eq!(limit.snapshot().in_flight, 1);

    gate.notify_one();
    holder.await?;
    queued.await?;
    Ok(())
}
```

## Assert on events

```rust
use limitful::{ControllerEvent, RateController, RejectReason};
use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

#[tokio::test(start_paused = true)]
async fn a_rejection_is_announced() -> anyhow::Result<()> {
    let seen: Arc<Mutex<Vec<RejectReason>>> = Arc::default();
    let record = seen.clone();
    let limit = RateController::builder(1)
        .max_queued(0)
        .on_event(move |event| {
            if let ControllerEvent::JobRejected { reason, .. } = event {
                record.lock().unwrap().push(*reason);
            }
        })
        .build()?;

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let busy = limit.spawn(async move {
        started.send(()).ok();
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await?; // the only slot is taken
    let _ = limit.run(async { Ok::<_, Infallible>(()) }).await;

    assert_eq!(*seen.lock().unwrap(), vec![RejectReason::QueueFull]);
    release.send(()).ok();
    busy.await?;
    Ok(())
}
```

(`max_queued(0)` means "start or reject", a valid zero-length queue.)
`unwrap()` on a test-local `Mutex` is deliberate. Listeners run after the
transition commits, so the rejection is recorded before `run` returns
([observability.md](./observability.md#delivery-guarantees)).

## Make randomness and coordination deterministic

Inject `random` so a probabilistic choice is fixed, then assert the **order**
it produces against an ordinary queued job — once for a draw below the
threshold and once above it. Latches (a oneshot, and `JobQueued` events
filtered by job id) replace sleeps, so every step happens at a known point.
`JobQueued` fires only for a job that has to wait; one admitted at once emits
only `JobStarted`.

```rust
use limitful::{ControllerEvent, JobOptions, RateController, Retry, RetryEvent, RetryPriority};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

/// Which runs first when the only slot frees: the retry's second attempt,
/// or an ordinary job that queued before it?
async fn first_after_backoff(draw: f64) -> anyhow::Result<Vec<&'static str>> {
    let limit = RateController::builder(1).max_queued(10).build()?;
    let (queued_tx, mut queued) = mpsc::unbounded_channel::<String>(); // ids of jobs that queued
    let _queued_events = limit.subscribe(move |event| {
        if let ControllerEvent::JobQueued { job_id, .. } = event {
            let _ = queued_tx.send(job_id.to_string());
        }
    });
    let order = Arc::new(Mutex::new(Vec::new()));

    // 1. A retrying job: attempt 1 runs at once and fails.
    let (failed_tx, failed_rx) = oneshot::channel();
    let failed_tx = Mutex::new(Some(failed_tx));
    let policy = Retry::<Flaky>::with_delay(Duration::from_millis(10))
        .attempts(2)
        .retry_priority(RetryPriority::Probabilistic(0.5))
        .random(move || draw) // the injected draw decides, so the outcome is fixed
        .on_event(move |event| {
            if let RetryEvent::AttemptFailed { .. } = event {
                if let Some(tx) = failed_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        });
    let retrying = tokio::spawn({
        let (limit, order) = (limit.clone(), order.clone());
        async move {
            policy
                .run_with(JobOptions::new().id("retry"), |attempt| {
                    let (order, first) = (order.clone(), attempt.attempt == 1);
                    limit.run_with(attempt.job_options(), async move {
                        if first {
                            return Err(Flaky);
                        }
                        order.lock().unwrap().push("retry");
                        Ok(())
                    })
                })
                .await
        }
    });
    failed_rx.await?; // the retry is now in its 10 ms backoff, holding no slot

    // 2. A blocker takes the only slot.
    let (started_tx, started_rx) = oneshot::channel();
    let (release, held) = oneshot::channel::<()>();
    let blocker = limit.spawn(async move {
        let _ = started_tx.send(());
        let _ = held.await;
        Ok::<_, Flaky>(())
    });
    started_rx.await?;

    // 3. An ordinary job queues first; then the backoff ends and attempt 2 queues behind it.
    let ordinary = limit.spawn_with(JobOptions::new().id("ordinary"), {
        let order = order.clone();
        async move {
            order.lock().unwrap().push("ordinary");
            Ok::<_, Flaky>(())
        }
    });
    wait_for(&mut queued, "ordinary").await?; // the ordinary job is queued
    wait_for(&mut queued, "retry").await?; // paused time jumped 10 ms; attempt 2 is queued

    // 4. Free the slot and let the queue decide.
    let _ = release.send(());
    blocker.await?;
    ordinary.await?;
    retrying.await??;
    let ran = order.lock().unwrap().clone();
    Ok(ran)
}

/// Waits until the job with this id has queued; fails instead of spinning if the
/// controller (and with it the event sender) went away first.
async fn wait_for(queued: &mut mpsc::UnboundedReceiver<String>, id: &str) -> anyhow::Result<()> {
    while let Some(queued_id) = queued.recv().await {
        if queued_id == id {
            return Ok(());
        }
    }
    anyhow::bail!("{id} never queued")
}

#[tokio::test(start_paused = true)]
async fn probabilistic_retry_priority_follows_the_injected_draw() -> anyhow::Result<()> {
    assert_eq!(first_after_backoff(0.25).await?, ["retry", "ordinary"]); // 0.25 < 0.5: the retry jumps the queue
    assert_eq!(first_after_backoff(0.75).await?, ["ordinary", "retry"]); // 0.75 >= 0.5: queued work goes first
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("flaky")]
struct Flaky;
```

For cross-instance behavior, `limitful_redis::testing::FakeRedis` runs the same
scripts in memory under the injected clock
([synchronization-provider.md](./synchronization-provider.md#testing));
`FakeRedis::set_available(false)` simulates an outage, `simulate_crash(instance)`
a crashed peer.

## Test your own code, not Limitful

Inject the controller handle your code uses, and build it with tiny limits
(`concurrency 1`, `max_queued 1`) so each branch of your error handling is
reachable in one or two calls. A policy closure (`classify`, a sampler, an
adaptive reducer) is a plain function: test it without a runtime
([adaptive-capacity-policy.md](./adaptive-capacity-policy.md#testing)).

## Matrix cases Rust reads differently

Newer decision records change what some rows of the shared
[matrix](../../testing.md) ask of Rust. The records win. A Rust test carries the
same case ID and asserts the Rust column.

| Case | What Rust asserts | Record |
| --- | --- | --- |
| LC-003, LC-010, TC-022 | At `CancelPending`, running work gets `graceful_shutdown_period`, then is dropped with `Cancelled { stage: Executing }`; with no period it is dropped at once | [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) |
| LC-006 | Work is dropped mid-task by `CancelPending`, and by `Drain` when a period ends. A drain with no period drops nothing ([awaiting the owner](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)) | D-248 |
| QA-021 | Caller cancellation while executing drops the work future: the caller is answered at once and the slot is released | D-248 |
| JO-024 | A higher number starts first, equal priorities start first in, first out, and the oldest queued job starts after at most 8 consecutive starts that overtook it | Rust's choice; the row is still open |
| JO-034 | The last caller to leave a shared job removes it if queued and drops its work if running | D-248 |
| JO-037, JO-038 | Each caller of a shared job keeps its own `deadline`, `id` and `cancellation`; `priority` and `cost` are `InvalidJobOptions` | [D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation) |
| RD-004, RD-023 | With no `classify`, only `Error::Task` is retried | [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure) |
| RD-008 | Terminal failures never reach `classify` | D-250 |
| RD-021 | `Retry::new()` is 3 attempts, a fixed 100 ms, no jitter | [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay) |
| RD-022 | A full queue is not retried unless `classify` opts in | D-250 |
| DGC-007, DGC-035, and required accumulator options (a batch bound and `accumulation_interval`) | A `compile_fail` doctest: `build()` does not compile, and a child policy without `max_queued` does not convert into `GroupPolicy` | [D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time), [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound) |
| DGC-005, DGC-006 | Rust has no group selector: the caller passes the key. The key given to `run` or `group` routes the work (DGC-005), and nothing exists that could throw while selecting (DGC-006 has no Rust test) | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| DGC-026 | The `QA` cases run through a group handle against a child with a stated queue bound. QA-022 has no counterpart: a child has no default bound | D-246 |
| DGC-028, DGC-029 | Still open in the matrix, so no Rust test carries these IDs. Until they are decided, Rust measures idle time from the moment a group became empty, and evicts the group that has been idle longest, one per new key and only when a new key needs the slot. Two tests pin that and say so | — |
| DGC-032 | The options a group policy has in v1: the queue bound, `overflow`, the stage timeouts, `graceful_shutdown_period` and `clock` (which is also the scheduler), and for a throughput group `pacing`, `minimum_start_spacing` and `quota`. Priority is set per job. Synchronization and adaptive capacity come after v1 | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| DGC-033 | A `compile_fail` doctest: a rate group has no throughput option. A job with a `cost` is `InvalidJobOptions` in a rate group | [D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy) |
