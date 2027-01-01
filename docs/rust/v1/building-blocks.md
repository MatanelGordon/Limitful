# Building blocks: Asyncband inside Limitful

This page is for contributors. It says which
[Apache Asyncband](https://github.com/apache/asyncband) primitive carries which
Limitful guarantee, and what stays Limitful's own code. Users never see any of
it: no public signature names an Asyncband type ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)).

> **Status:** design for the implementation. Every example below compiles
> against Asyncband 0.8.1 in the [documentation harness](./_dx-harness/README.md).

## What Limitful uses

| Guarantee | Asyncband primitive | Limitful's own part |
| --- | --- | --- |
| At most `N` in flight; a group's and the global ceiling; `max_concurrent_batches` | `semaphore::Semaphore`, owned permits | Which job gets the next slot: only the queue head waits on the semaphore |
| A sampled limit changes while jobs run | `Semaphore::reduce_permits`, `Semaphore::release` | The sampler, clamping to `N`, `max_scaling_delta` |
| `max_queued` and the bounded waiting room | Two semaphores: `try_acquire`, `acquire_owned` | The queue: priority, deadlines, timeouts, cancellation by stage |
| `close(mode)` and `closed()` | `shutdown`: a request plus a guard held by each job | Drain versus cancel-pending, the grace period, and the escalation in [D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse) |
| One outcome for every coalesced caller; one `flush` result for every flusher | `completion` | The in-flight map and its attach count |
| One answer per job: `JobHandle`, each accumulator item | `oneshot` | Mapping to `Error<E>` |
| Tests that gate on events, not sleeps | `latch::Latch` (dev only) | The test cases |

Limitful still needs tokio for timers and `spawn`
([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)).
Asyncband replaces synchronization, not the runtime.

## Slots

A running job owns one permit and returns it when it ends, whatever way it
ends. A sampler that lowers the limit while jobs run must not interrupt them.
`reduce_permits` records the cut as a deficit that returning permits repay, so
the limit converges as jobs finish:

```rust
use asyncband::semaphore::Semaphore;
use std::sync::Arc;

#[test]
fn slots_follow_the_sampled_limit() {
    // RateController::builder(4): four slots. A running job owns one permit.
    let slots = Arc::new(Semaphore::new(4));
    let mut running: Vec<_> = (0..4)
        .map(|_| slots.clone().try_acquire_owned(1).expect("a free slot"))
        .collect();

    // The sampler lowers the limit to 2 while four jobs run. Nothing is
    // interrupted: a deficit of 2 is recorded instead.
    slots.reduce_permits(2);
    running.truncate(2); // two jobs finish and repay the deficit
    assert_eq!(slots.available_permits(), 0);

    // The sampler raises the limit to 3: one more slot opens at once.
    slots.release(1);
    assert_eq!(slots.available_permits(), 1);
}
```

tokio's semaphore can only forget idle permits; [RS-020](./decisions.md#option-a--tokiosync-tokio-util-and-limitfuls-own-code)
shows the difference.

## Admission

The queue is Limitful's: it orders by priority, enforces deadlines and the
three timeout stages, and reports cancellation by stage. The semaphore's own
FIFO line never stands in for it. Only the job at the head of the queue waits
for a slot, so the semaphore never decides who runs next.

Queue capacity and the waiting room are plain counts, so they are semaphores
too. A timeout or a dropped caller drops the pending acquire, and Asyncband
gives the seat back:

```rust
use asyncband::semaphore::{OwnedSemaphorePermit, Semaphore};
use std::{sync::Arc, time::Duration};

/// Why a submission was refused, as `Error` reports it.
#[derive(Debug, PartialEq)]
enum Refused {
    QueueFull,
    WaitingRoomFull,
    TimedOut,
}

/// `Overflow::Reject`: one queue entry or an immediate refusal.
fn admit(queue: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, Refused> {
    queue.clone().try_acquire_owned(1).ok_or(Refused::QueueFull)
}

/// `Overflow::Wait`: a seat in the bounded waiting room, then a queue entry. A
/// timeout or a dropped caller drops the pending acquire, which gives the seat back.
async fn admit_waiting(
    queue: &Arc<Semaphore>,
    waiting_room: &Semaphore,
    pre_admission_timeout: Duration,
) -> Result<OwnedSemaphorePermit, Refused> {
    let _seat = waiting_room
        .try_acquire(1)
        .ok_or(Refused::WaitingRoomFull)?;
    tokio::time::timeout(pre_admission_timeout, queue.clone().acquire_owned(1))
        .await
        .map_err(|_| Refused::TimedOut)
}

#[tokio::test(start_paused = true)]
async fn a_full_queue_refuses_or_waits_in_a_bounded_room() {
    let queue = Arc::new(Semaphore::new(1)); // max_queued(1)
    let waiting_room = Semaphore::new(1); // Overflow::Wait { max_waiting: 1 }
    let _entry = admit(&queue).expect("room in the queue");

    assert_eq!(admit(&queue).err(), Some(Refused::QueueFull));
    let waited = admit_waiting(&queue, &waiting_room, Duration::from_millis(50)).await;
    assert_eq!(waited.err(), Some(Refused::TimedOut));
    assert_eq!(waiting_room.available_permits(), 1); // the seat came back
}
```

`acquire(n)` would let one job hold several permits. It is not used for a
weighted cost: a large request waiting at the head of the semaphore holds up
every smaller one behind it, which is the starvation problem that keeps
[D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)
open.

## Lifecycle

Each queued or running job holds a clone of the controller's
`ShutdownGuard`. `close(mode)` requests shutdown and drops the controller's own
guard. `closed()` resolves when the last guard is gone.

Awaiting a `Shutdown` handle requests shutdown. `closed()` must never close the
controller, so it first waits for the request through a `ShutdownWatch`:

```rust
use asyncband::shutdown;

#[tokio::test]
async fn closed_waits_for_close_and_for_every_job() {
    // The controller keeps the first guard; every queued or running job holds a clone.
    let (shutdown, controller_guard) = shutdown::new();
    let job_guard = controller_guard.clone();
    let watch = controller_guard.watch();

    // closed(): never requests shutdown itself. It waits for close(), then for the jobs.
    let closed = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            watch.shutdown_requested().await;
            shutdown.await;
        }
    });

    // close(Shutdown::Drain): request, and let go of the controller's own guard.
    shutdown.request_shutdown();
    drop(controller_guard);
    assert!(!closed.is_finished()); // a job is still running

    drop(job_guard); // the last job finishes
    closed.await.expect("closed() resolves");
}
```

## Shared outcomes

A coalesced job's outcome goes to every attached caller, including one that
attaches just before the job ends. `completion` gives one value to many
waiters, and a late waiter sees it at once:

```rust
use asyncband::completion;

#[tokio::test]
async fn every_attached_caller_sees_the_one_outcome() {
    // The shared job owns the completer; each attached caller holds a clone.
    let (completer, first) = completion::new::<Result<u32, &'static str>>();
    let second = first.clone();

    tokio::spawn(async move {
        // The job leaves the in-flight map before it publishes, so a call that
        // arrives after this point starts a new job instead of reading this one.
        let _ = completer.complete(Ok(42));
    });

    assert_eq!(first.wait().await, Ok(&Ok(42)));
    assert_eq!(second.wait().await, Ok(&Ok(42)));
}
```

The in-flight map is Limitful's own `Mutex<HashMap<String, Entry>>`. Each entry
holds a `Completion`, the number of attached callers, and the job's
cancellation token. Every step takes the lock briefly and never across an
`.await`:

1. **Call.** If an entry exists for the key, add one caller and clone its
   `Completion`. Otherwise insert an entry and spawn the job.
2. **Caller leaves** (cancelled, dropped, or its start deadline passed while the job was queued). Subtract one caller. The last one
   out removes the entry and cancels the job, following
   [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped):
   queued work is removed and running work is dropped.
3. **Job ends.** Remove the entry if it is still this job's, then publish the
   outcome. A call that arrives after the removal starts a new job: nothing is
   cached.

`OnceMap` and `singleflight` do not fit; see the table below. A completion that
is abandoned without a value means the job's task panicked, and every attached
caller panics in turn ([RS-021](./decisions.md#rs-021-how-does-rust-expose-call-coalescing)).

## One answer per job

`spawn`'s `JobHandle` and each accumulator item wait for exactly one value, sent
once. A send fails only when the receiver is gone, which means the caller left:

```rust
use asyncband::oneshot;

#[tokio::test]
async fn a_batch_answers_each_item_once() {
    // One channel per submitted item: the batch task holds the sender, the
    // caller's `Submit` future holds the receiver.
    let (sender, receiver) = oneshot::channel::<Result<u32, String>>();
    tokio::spawn(async move {
        let _ = sender.send(Ok(7)); // Err only if the caller already gave up
    });
    assert_eq!(receiver.await, Ok(Ok(7)));
}
```

## Deterministic tests

Limitful's own tests wait for a state, not for time. A latch counts down as
jobs reach a point, and the test waits for zero:

```rust
use asyncband::latch::Latch;
use std::sync::Arc;

#[tokio::test]
async fn both_jobs_are_running_before_the_assertion() {
    // A test gate, not a sleep: the test waits until both jobs have started.
    let started = Arc::new(Latch::new(2));
    for _ in 0..2 {
        let started = Arc::clone(&started);
        tokio::spawn(async move {
            started.count_down();
        });
    }
    started.wait().await;
    assert_eq!(started.count(), 0);
}
```

## Considered and not used

| Module | Why not |
| --- | --- |
| `once_map::OnceMap` | No remove-if: the coalescing map and the dynamic group table must drop an entry only while it is idle, in the same step that attaches to it. Worth revisiting for values computed once and kept, such as a per-scope registration in v1.1 |
| `singleflight` | A cancelled leader makes the next caller run its own function again, and errors are not shared. Both break [D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls) |
| `mpsc` | Bounded but FIFO only, and callers waiting in `send` are not bounded: the queue needs priority, deadlines, and a bounded waiting room |
| `broadcast` | Drops values for slow receivers. Events are synchronous callbacks ([RS-010](./decisions.md#rs-010-how-are-events-delivered)), and a queued subscription must count what it drops ([D-242](../../decisions.md#d-242-a-queued-event-subscription-may-drop-telemetry-and-counts-what-it-drops)) |
| `watch` | `Probe` publishes through tokio's `watch` ([RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value)), and comes after v1 |
| `mutex`, `rwlock` | Every critical section is short and synchronous; `std::sync::Mutex` fits, and an async lock would invite holding it across an `.await` |
| `event`, `waitgroup` | `Latch` covers the test gates; `waitgroup` is used inside `shutdown`, not directly |
| `pool`, `barrier`, `phaser`, `condvar`, `mpmc`, `spmc`, `blocking`, `once_cell`, `lazy_cell` | No Limitful need |

## Features

```toml
[dependencies]
asyncband = { version = "0.8", features = ["semaphore", "shutdown", "completion", "oneshot"] }

[dev-dependencies]
asyncband = { version = "0.8", features = ["latch"] }
```

Asyncband turns nothing on by default, so each feature is one module. Its MSRV,
1.86, is Limitful's.

## If Asyncband goes away

Asyncband is 0.x and incubating at Apache. Limitful pins the minor version and
upgrades deliberately. Each use has a fallback that changes no public API:

| Asyncband | Fallback |
| --- | --- |
| `semaphore` | `tokio::sync::Semaphore` plus Limitful's own deficit counter |
| `shutdown` | `tokio_util::task::TaskTracker` plus a request flag |
| `completion` | `tokio::sync::watch` carrying an `Option<Arc<T>>` |
| `oneshot` | `tokio::sync::oneshot` |
| `latch` | `tokio::sync::Barrier` or `Notify` |
