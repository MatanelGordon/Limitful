# Building blocks: what carries each guarantee

This page is for contributors. It says which part of the crate carries which
Limitful guarantee, and where [Apache Asyncband](https://github.com/apache/asyncband)
is used. Users never see any of it: no public signature names an Asyncband
type ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)).

> **Status:** describes `rust/main/src` as built. Core uses one Asyncband
> module, `completion`, in four places: the `closed()` of a controller, of a
> dynamic group controller and of an accumulator, and the outcome of a shared
> job. The two examples below compile against Asyncband 0.8.1
> in the [documentation harness](./_dx-harness/README.md).

## What carries each guarantee

| Guarantee | Carried by | Source |
| --- | --- | --- |
| At most `N` in flight | A count of running jobs, compared with the limit when a job starts | `engine/gate.rs`, `engine/schedule.rs` |
| A sampled limit changes while jobs run | The effective limit is a number, clamped to `1..=N` and to `max_scaling_delta` per sample | `engine/sampling.rs` |
| At most `limit` credits per period; quotas; pacing | Credit accounts, computed when asked and never by a ticking task | `engine/credits.rs`, `engine/window.rs` |
| One in-flight ceiling shared by several engines | A count plus the engines waiting for a slot, ordered by the submission number of their next job | `engine/ceiling.rs` |
| `max_queued` and the bounded waiting room | The lengths of the engine's queue and of its ordered set of waiting callers | `engine/queue.rs`, `engine/schedule.rs` |
| Priority, first in first out, no starvation | An ordered set by priority and age, with a count of the starts that overtook the oldest job | `engine/queue.rs` |
| Execution timeouts of running work | Its own future waits for the moment too, on the runtime that polls it, and then asks the engine | `engine/alarm.rs`, `engine/admitted.rs` |
| Stage timeouts, start deadlines, pacing, the grace period, sampling | A timer task of the engine on each runtime that has a job in it which needs a timer, started when something becomes due | `engine/timer.rs` |
| One winner between a start, a timeout and a cancellation | Every change of a job's phase happens under the engine's lock | `engine/ticket.rs` |
| `close(mode)` | A lifecycle state in the engine | `engine/shutdown.rs` |
| `closed()` | Asyncband `completion` | `engine/mod.rs`, `dynamic/registry.rs`, `accumulator/core.rs` |
| One outcome for every caller of a shared job | Asyncband `completion`, plus Limitful's map of jobs in flight | `shared.rs` |
| `JobHandle`: one answer, and a panic raised again | tokio's `JoinHandle` | `spawn.rs` |
| Cancellation | tokio-util's `CancellationToken` | `run.rs`, `spawn.rs`, `shared.rs` |
| Events delivered by the thread that committed them, and `closed()` after the last | A queue of pending events per thread and utility, and a count of the undelivered | `events.rs` |
| One limit per key, and a bound on the keys | A map of child engines behind one read-write lock; a key that is being created holds one of the `max_active_groups` places | `dynamic/registry.rs`, `dynamic/creation.rs` |
| A group with work is never evicted | Only a group with nothing queued, running or waiting, for the whole time to live, may leave, and only when a new key needs its place | `dynamic/registry.rs` |
| `global_concurrency` across groups | The shared ceiling, one for all child engines | `engine/ceiling.rs` |
| A batch never exceeds its size or weight bound | The size and weight of the batch that is forming are kept as items come and go, from the stored weights, by pure steps that a test checks against a walk of the queue | `accumulator/plan.rs` |
| `max_concurrent_batches` | A count of running batches, under the accumulator's lock | `accumulator/state.rs`, `accumulator/batching.rs` |
| One result for each caller of a batch | One cell per item, settled once under the accumulator's lock | `accumulator/submit.rs`, `accumulator/correlate.rs` |
| The accumulation window and the accumulator's timeouts | No timer task: each `Submit` future waits for its own item's moments on the runtime that polls it, with the alarm that a job's future uses, and every step under the lock first catches up with what is over | `engine/alarm.rs`, `accumulator/submit.rs`, `accumulator/signals.rs` |

Limitful needs tokio for timers and `spawn`
([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)).
Asyncband supplies one synchronization primitive, not a runtime.

## The engine

Every controller is a handle to one engine. The engine keeps its whole state
behind one `std::sync::Mutex`: the gate, the queue, the waiting callers, the
jobs, the lifecycle state and the wake-ups of its timer tasks. The lock is
never held across an `.await`.

No user code runs while the lock is held. A change collects what it causes
(wakers, events, timer tasks to start, the `closed()` completion, a wake-up
for the shared ceiling) and runs it after unlocking. A sampler is called
between two locked steps. A waker is the caller's code too: a job's ticket
clones and drops it with its own small lock released.

Every change first applies what time alone has brought since the last one:
expired deadlines and timeouts, credits that are back, the end of the grace
period. So a late timer never lets a job start after its deadline, or after
the grace period.

The gate is an enum: slots for a `RateController`, credits for a
`ThroughputController`. Both share the queue, the timeouts and the lifecycle.

## Slots

A running job is one unit of `in_flight`. A job starts only when `in_flight` is
below the effective limit, and the count goes down when the job is over,
whatever way it ends. There are no permits to hand out or to lose.

A sampler that lowers the limit assigns a smaller number. Nothing is
interrupted: no job starts until enough running jobs have finished. A sampler
that raises it lets the queue's head start at once.

The start is one step under the lock: the slot is taken, credits are spent and
`JobStarted` is queued. Dropping the job after that does not undo it; the slot
is free again once the work is gone. `Run` declares the work before the
admission guard, so the work future is dropped first.

## Admission

The queue is Limitful's own code. It orders by priority, then by age, and
starts the oldest job after eight starts in a row that overtook it. The queue
counts its starts and notes the count when a job arrives, so a job that
leaves does not make the jobs behind it wait again. Deadlines and the three
stage timeouts are entries in one ordered set of expiries.

A new job is checked, inserted, and started at once if nothing is ahead of it
and the gate agrees. Otherwise it enters the queue if there is room. With a
full queue the overflow policy decides: the job is refused, or its caller
waits in an ordered set whose size is the waiting room's bound. As room
appears, waiting callers move into the queue in arrival order. A caller that
leaves costs a lookup, however many are waiting.

A job that is queued or waiting holds no slot. Cancelling it, or letting its
timeout pass, removes it under the lock, so it can never start later.

A weighted concurrency cost is not built: a large job at the head would hold
back every smaller one, which keeps
[D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)
open. A `RateController` refuses an explicit `cost`.

## Timers

**The engine's timers.** An engine keeps one timer task on each runtime that
has a job in it which needs a timer, or has had one, found by the runtime's id.
Only such a job has shown that the runtime has a time driver. A job needs a
timer when it has a deadline, or when its controller has a timeout, a grace
period, a sampler or a throughput limit. The task waits for the earliest
moment at which time changes something: a start deadline or a stage timeout,
the moment credits allow the next start, the end of the grace period, or the
next sample. A job that waits therefore has no sleep of its own, and a queued
job is timed whether or not its future is polled. A job counts for the runtime
that polls it: a future that moves takes its job along at its next poll. Each
task does the same work for everybody, so a runtime that is idle, whose thread
is blocked, or that has shut down delays no timeout of a job that is polled
elsewhere. A task is spawned when something becomes due, sleeps on the
controller's `Clock`, holds only a weak reference to the engine, and ends when
nothing is due, or when its runtime has no job left, no sample is due and
another task is there. A builder spawns nothing.

**Two more waits.** Running work also sleeps until its execution timeout, in
the future that runs it, so that a future awaited outside a runtime after it
started still stops on time. And `closed` waits for the end of the grace period
itself, for the case that every job sits on a runtime that nobody drives. When
any of these waits ends, the engine decides under its lock: a start at that
very moment wins, otherwise the job has timed out.

A job that needs a timer must therefore be submitted from inside a tokio
runtime; otherwise it is refused with `InvalidJobOptions`. A runtime that an
earlier call came from does not count.

## Lifecycle

`close(mode)` moves the engine through named states: `Created`, `Running`,
`Draining` or `Cancelling`, then `Closed`. A drain may escalate to
cancel-pending ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse));
nothing else changes a shutdown that has begun. The grace period is a due time: when it passes,
running work is told to stop and queued jobs are cancelled. The engine is
closed when its map of jobs is empty, so no job needs to hold a guard.

`closed()` must resolve for every waiter, early or late, and must never close
the controller itself. That is what `completion` gives: one value for many
waiters, and a late waiter sees it at once.

```rust
use asyncband::completion;

#[tokio::test]
async fn closed_resolves_for_early_and_late_waiters() {
    // The engine owns the completer. Every `closed()` call waits on the completion.
    let (closer, closed) = completion::new::<()>();
    let early = tokio::spawn({
        let closed = closed.clone();
        async move { closed.wait().await.is_ok() }
    });

    // The last job of a closing engine is gone. The engine takes the completer
    // under its lock and completes it after unlocking.
    let _ = closer.complete(());

    assert!(early.await.expect("the waiter ran"));
    assert!(closed.wait().await.is_ok()); // a late waiter
}
```

## Dynamic groups

A `DynamicGroupController` owns no queue and no slots of its own. Each group is
an engine like the one behind a `RateController` or a `ThroughputController`,
created from the policy `configure_group` returns. The groups live in a map
behind one read-write lock, which is taken before an engine's lock and never
after one. `configure_group`, listeners, clocks and a key's `Display` are all
called without it.

Creating a group reserves one of the `max_active_groups` places first, so two
first jobs for one key create one group, and the bound holds while
`configure_group` runs. There is no eviction timer: when a new key finds every
place taken, the group that has been idle longest, and for at least the time to
live, makes room. If none qualifies, the new key is refused
([D-122](../../decisions.md#d-122-eviction-never-discards-live-work)).

`global_concurrency` is the shared ceiling of the table above, handed to every
child engine. `close(mode)` closes every child, and `closed()` is a
`completion` that resolves when the last child has closed.

## Batches

An `AsyncAccumulator` keeps its queue, its running batches and its due times
behind one `std::sync::Mutex`, like an engine, and runs nothing of the caller's
while holding it. A batch closes on its size or weight bound, on its window, on
`flush()` or on a drain, and what waited for a batching slot starts when one is
free. Which items it takes is kept as a running size and weight, so a batch
cannot exceed its bound by construction, except one
over-max item running alone under `OverMaxPolicy::RunAlone`.

Each batch runs as a tokio task on a runtime that is being driven when the
batch becomes due, or else on the runtime of its first item; a task that has
not called the batch function moves to another caller's runtime when its own
shuts down. It
waits for the injected controller if there is one, calls the batch function
once, matches the results to the inputs, and calls the compensation function
for the items whose callers did not receive a result. Every item has a cell of
its own for its outcome, so one caller leaving never touches the batch or the
other callers. `closed()` is again a `completion`; it resolves when nothing is
queued, every batch function has returned and every compensation call has
finished.

## Shared outcomes

The outcome of a shared job goes to every attached caller, including one that
attaches just before the job ends:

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

The map of jobs in flight is Limitful's own
`Mutex<HashMap<String, Arc<Shared>>>`. Each entry holds the job (its
`Completion` and its cancellation token) and its attached callers. Every step
takes the lock briefly and never across an `.await`:

1. **Call.** If an entry exists for the key, add one caller. Otherwise insert
   an entry, submit the job, and run it as a tokio task.
2. **Caller leaves** (cancelled, dropped, or its start deadline passed while
   the job was queued). Subtract one caller. The last one out removes the
   entry and cancels the job, following
   [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped):
   queued work is removed and running work is dropped.
3. **Job ends.** Remove the entry if it is still this job's, then publish the
   outcome. A call that arrives after the removal starts a new job: nothing is
   cached.

A panic in the shared work is caught in its task and published like an
outcome, and every attached caller panics in turn
([RS-021](./decisions.md#rs-021-how-does-rust-expose-call-coalescing)). A
completion that is abandoned without a value means the runtime shut down
before the job ended; its callers get `Cancelled` with the stage the job was
in.

## Deterministic tests

Limitful's own tests wait for a state, not for time. A job is held open with
a `tokio::sync::oneshot` channel and released by the test, a
`tokio::sync::Barrier` proves that jobs really run together, and recorded
events prove the order. Time is tokio's paused clock or a `ManualClock`
([testing.md](./testing.md#latches-not-sleeps)).

## Considered and not used

[RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block) planned
more Asyncband modules than the crate uses. These are the modules that were
considered, and why the code does without them:

| Module | Why not |
| --- | --- |
| `semaphore` | The queue decides who starts next, so a slot is only ever taken for the queue's head, under the engine's lock. A count does that, and lowering a sampled limit is an assignment. The shared ceiling must serve the oldest submission first across engines, which is not the order in which engines ask |
| `shutdown` | The engine already knows every job it holds, so it is closed when that map is empty. Shutdown also has two modes, an escalation and a grace period that stops running work, which a request plus guards does not express |
| `oneshot` | `JobHandle` wraps tokio's `JoinHandle`, which carries the one result and a panic |
| `once_map::OnceMap` | No remove-if: the map of shared jobs must drop an entry only while no caller is attached, in the same step that attaches to it |
| `singleflight` | A cancelled leader makes the next caller run its own function again, and errors are not shared. Both break [D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls) |
| `mpsc` | Bounded but first in first out only, and callers waiting in `send` are not bounded: the queue needs priority, deadlines, and a bounded waiting room |
| `broadcast` | Drops values for slow receivers. Events are synchronous callbacks ([RS-010](./decisions.md#rs-010-how-are-events-delivered)), and a queued subscription must count what it drops ([D-242](../../decisions.md#d-242-a-queued-event-subscription-may-drop-telemetry-and-counts-what-it-drops)) |
| `watch` | `Probe` publishes through tokio's `watch` ([RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value)), and comes after v1 |
| `mutex`, `rwlock` | Every critical section is short and synchronous; `std::sync::Mutex` fits, and an async lock would invite holding it across an `.await` |
| `latch`, `event`, `waitgroup` | Only tests would use them, and tokio's `oneshot` and `Barrier` already gate the tests |
| `pool`, `barrier`, `phaser`, `condvar`, `mpmc`, `spmc`, `blocking`, `once_cell`, `lazy_cell` | No Limitful need |

## Features

```toml
[dependencies]
asyncband = { version = "0.8.1", features = ["completion"] }
```

Asyncband turns nothing on by default, so each feature is one module. Its MSRV,
1.86, is Limitful's.

## If Asyncband goes away

Asyncband is 0.x and incubating at Apache. Limitful upgrades it deliberately.
The one use has a fallback that changes no public API:

| Asyncband | Fallback |
| --- | --- |
| `completion` | `tokio::sync::watch` carrying an `Option<Arc<T>>` |
