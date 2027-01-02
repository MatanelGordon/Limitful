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

`advance(..).await` moves the clock from timer to timer. At each one it yields
for as long as tasks keep using the clock, and a Limitful utility reads its
clock at every change of its state, so work that a timer sets off — a freed
slot starting the next job, and that one the next — runs at that timer's
instant, however long the chain is. Time moves on once 32 yields in a row
have passed with the clock unused; work that never uses the clock gets those
32 yields and no more. That is exact on a `current_thread` runtime, which
`#[tokio::test]` uses. On a multi-threaded runtime another worker may still
be in the middle of something, so assert exact instants on `current_thread`
only. An `advance` too large for the clock to represent panics.

Submission is explicit: polling the `Run` once submits it,
so the test knows the job is queued before time moves. A `yield_now()` is not
a barrier — tokio does not promise which task runs next.

`impl Clock for Arc<C>` lets a service that picks its clock at run time hand
one `Arc<dyn Clock>` to every builder.

A job's timeout is timed by the engine's timer task on the job's runtime, which
`advance` lets run. A `spawn`ed job reacts to the clock by itself, because its
task is woken. A pinned `Run` that the test polls by hand reports its outcome
when the test polls or awaits it again, as `second.await` does above. A queued
job has left the snapshot by then; running work is counted until its future is
polled and drops it.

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

(`max_queued(0)` means "start or reject", a valid zero-length queue for a
controller. An accumulator's `build()` refuses `0`.)
`unwrap()` on a test-local `Mutex` is deliberate. Listeners run after the
transition commits, so the rejection is recorded before `run` returns
([observability.md](./observability.md#delivery-guarantees)).

## Make randomness and coordination deterministic

Inject `random` so that jitter is fixed, then assert the exact instants. A
backoff function draws its jitter from `ctx.random()`; with a fixed source and
paused time, each attempt starts at a known millisecond.

```rust
use limitful::{Error, Retry};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// The policy under test: 100 ms, then 200 ms, each shortened by up to half.
fn jittered() -> Retry<Flaky> {
    Retry::with_backoff(|ctx| {
        let full = Duration::from_millis(100) * ctx.attempt;
        full.mul_f64(1.0 - ctx.random() / 2.0)
    })
}

#[tokio::test(start_paused = true)]
async fn jitter_follows_the_injected_draw() -> anyhow::Result<()> {
    let policy = jittered().random(|| 0.5); // every draw is 0.5: each wait is three quarters of its full length
    let start = Instant::now();
    let began = Arc::new(Mutex::new(Vec::new()));

    let result = policy
        .run(|| {
            began.lock().unwrap().push(start.elapsed());
            async { Err::<(), _>(Error::Task(Flaky)) }
        })
        .await;

    assert!(matches!(result, Err(Error::RetryExhausted { errors, .. }) if errors.len() == 3));
    let millis = Duration::from_millis;
    assert_eq!(*began.lock().unwrap(), [millis(0), millis(75), millis(225)]); // waits of 75 ms and 150 ms
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("flaky")]
struct Flaky;
```

A schedule draws its own numbers, so `random` does not reach backon's
`with_jitter()`: test such a policy without jitter, or assert bounds.

For cross-instance behavior, `limitful-redis` (v1.1, not in v1) brings
`limitful_redis::testing::FakeRedis`, which runs the same scripts in memory
under the injected clock
([synchronization-provider.md](./synchronization-provider.md#testing));
`FakeRedis::set_available(false)` simulates an outage, `simulate_crash(instance)`
a crashed peer.

## Test your own code, not Limitful

Inject the controller handle your code uses, and build it with tiny limits
(`concurrency 1`, `max_queued 1`) so each branch of your error handling is
reachable in one or two calls. A policy closure (`classify`, a sampler, and
after v1 an adaptive reducer) is a plain function: test it without a runtime
([adaptive-capacity-policy.md](./adaptive-capacity-policy.md#testing)).

## Matrix cases Rust reads differently

Newer decision records change what some rows of the shared
[matrix](../../testing.md) ask of Rust. The records win. A Rust test carries the
same case ID and asserts the Rust column.

| Case | What Rust asserts | Record |
| --- | --- | --- |
| LC-003, LC-010, TC-022 | At `CancelPending`, running work gets `graceful_shutdown_period`, then is dropped with `Cancelled { stage: Executing }`; with no period it is dropped at once | [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) |
| LC-006 | Work is dropped mid-task by `CancelPending`, and by `Drain` when a period ends. A drain with no period drops nothing ([confirmed by the owner](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)) | D-248 |
| QA-021 | Caller cancellation while executing drops the work future: the caller is answered at once and the slot is released | D-248 |
| JO-024 | A higher number starts first, equal priorities start first in, first out, and the oldest queued job starts after at most 8 consecutive starts that overtook it | Rust's choice; the row is still open |
| JO-034 | The last caller to leave a shared job removes it if queued and drops its work if running | D-248 |
| JO-037, JO-038 | Each caller of a shared job keeps its own `deadline`, `id` and `cancellation`; `priority` and `cost` are `InvalidJobOptions` | [D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation) |
| TC-009, TC-010, TC-017, TC-018 | Still blocked in the matrix. Until they are decided, Rust does what the [throughput page](./throughput-controller.md#follow-a-providers-limit-changes-at-runtime) says: a smooth gap is `cost × per / limit` from the real start and ends when the timer fires; a late wake-up starts what that moment allows and nothing for the time missed; an update is staged as the page's table says, and a sliding window counts the starts made before it; a smaller quota clamps the balance at once and evicts nothing. The tests that pin this carry the ID and say that the row is blocked | — |
| RD-004, RD-023 | With no `classify`, only `Error::Task` is retried | [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure) |
| RD-007 | A cancelled backoff ends at once with `Cancelled`. The stage is `Executing` once an attempt may have run, and `PreAdmission` while every attempt was refused. A token that fired while an attempt failed ends the operation the same way: `classify` is not asked and no wait is announced | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller), [D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry) |
| RD-008 | Terminal failures never reach `classify`: `Cancelled` from any source, `Closed`, `DeadlineUnreachable`, `InvalidJobOptions`, `InvalidGroupConfiguration`, `ContractViolation`, and an attempt that timed out waiting at or after the caller's deadline. One is returned as itself while no attempt may have run. After that, one that says its own job never started is the `ended_by` of `RetryExhausted`, and such a result is terminal for an outer `Retry` too | D-250, RS-006 |
| RD-009 | A single declined failure is returned as it is. After earlier failures the result is `RetryExhausted` with every error, the declined one last | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller); D-017 leaves it open |
| RD-010 | Every attempt's error comes back, one entry per attempt, also when the last attempt ended after an `at` deadline. A deadline that refused the next backoff after an attempt ran is not an entry: it is `ended_by` | RS-006, [D-017](../../decisions.md#d-017-exhausted-retries-surface-an-aggregated-error) |
| RD-011 | The backoff function receives the attempt number, its error, the time since the first attempt and a random source. There is no item, because the closure owns its input, and there are no metrics | RS-006 |
| RD-015, RD-016 | Not in Rust v1: there is no deferred retry | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| RD-017 to RD-020 | Not in Rust v1: the rows are blocked, so there is no `retry_priority`. A caller sets `JobOptions::priority` from `attempt.attempt` | RS-006 |
| RD-021 | `Retry::new()` is 3 attempts, a fixed 100 ms, no jitter | [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay) |
| RD-022 | A full queue is not retried unless `classify` opts in; the same holds for the other admission refusals, `AlreadyQueued` and `UnmatchedGroup` included | D-250 |
| DGC-007, DGC-035, and required accumulator options (a batch bound and `accumulation_interval`) | A `compile_fail` doctest: `build()` does not compile, and a child policy without `max_queued` does not convert into `GroupPolicy` | [D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time), [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound) |
| DGC-005, DGC-006 | Rust has no group selector: the caller passes the key. The key given to `run` or `group` routes the work (DGC-005), and nothing exists that could throw while selecting (DGC-006 has no Rust test) | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| DGC-026 | The `QA` cases run through a group handle against a child with a stated queue bound. QA-022 has no counterpart: a child has no default bound | D-246 |
| DGC-028, DGC-029 | Still open in the matrix, so no Rust test carries these IDs. Until they are decided, Rust measures idle time from the moment a group became empty, and evicts the group that has been idle longest, one per new key and only when a new key needs the slot. Two tests pin that and say so | — |
| DGC-032 | The options a group policy has in v1: the queue bound, `overflow`, the stage timeouts, `graceful_shutdown_period` and `clock` (which is also the scheduler), and for a throughput group `pacing`, `minimum_start_spacing` and `quota` (`Quota::Manual` is refused as an invalid policy: a group has no `adjust_quota`). Priority is set per job. Synchronization and adaptive capacity come after v1 | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| DGC-033 | A `compile_fail` doctest: a rate group has no throughput option. A job with a `cost` is `InvalidJobOptions` in a rate group | [D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy) |
