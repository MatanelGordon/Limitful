# Limitful for Rust

Limitful bounds how much work your service starts and how much of it may be in
flight at once — with a **bounded queue**, per-stage timeouts, typed errors,
and events — so a burst of requests turns into a controlled line instead of an
outage. You hand it a future; it decides when that future may run. Controllers
are cheap `Clone` handles, work runs inline in your task (borrowing works, no
`'static`), and every outcome is a `Result<T, limitful::Error<E>>`.

> **Status:** v1 is implemented in the [`limitful` crate](../../../rust/main/README.md)
> and its adapter crates under [`rust/`](../../../rust). These pages describe that
> API, and their Rust examples are compiled against the crates
> ([`_dx-harness/check.sh --real`](./_dx-harness/README.md)). Pages marked
> *v1.1* or *after v1* are designs for later releases. Behavior is owned by the
> language-neutral [specification](../../README.md). Rust-specific choices are
> recorded in [decisions.md](./decisions.md) (`RS-nnn`), backed by
> [research.md](./research.md), and reviewed in [dx-review.md](./dx-review.md).

## Install

```toml
[dependencies]
limitful = "0.1"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

The examples on this page also use these crates; add them to run the quick
start as written:

```toml
anyhow = "1"
futures = "0.3"
reqwest = "0.13"
thiserror = "2"
```

Core needs Rust 1.86 or newer (edition 2024) and tokio 1.49 or newer
([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)).
Core uses [Apache Asyncband](./building-blocks.md) internally; you never
name an Asyncband type, and you do not add it yourself ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)).
Integration crates follow their dependencies' MSRVs: `redis` 1.x,
`deadpool-redis` 0.23, and `tonic` 0.14 need Rust 1.88, so the integration
examples are checked on current stable, not on 1.86. Core has no optional
dependencies. Integrations are separate crates
([RS-014](./decisions.md#rs-014-how-are-adapters-packaged)); the Cargo features
each recipe needs are listed on [integrations.md](./integrations.md#cargo-features-per-recipe):

| Crate | Add it when you want | Ships |
| --- | --- | --- |
| `limitful-tower` | A tower `Layer` for axum, tonic, or hyper | v1 |
| `limitful-telemetry` | Limitful events as `tracing` events (`tracing` feature); counters, gauges, and histograms through the `metrics` facade (`metrics` feature) | v1 |
| `limitful-opentelemetry` | OpenTelemetry instruments | v1 |
| `limitful-redis` | Coordination across instances through Redis (redis-rs, or `fred` feature) | v1.1 |
| `limitful-reqwest` | A `reqwest-middleware` middleware | After v1 |

## Quick start

```rust
use limitful::RateController;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // At most 8 requests in flight; up to 100 more wait in a bounded queue.
    let limit = RateController::builder(8).max_queued(100).build()?;
    let client = reqwest::Client::new();

    let calls = (1..=50).map(|page| {
        let client = &client;
        // Build the request inside the job, so nothing starts before admission.
        limit.run(async move {
            let url = format!("https://api.example.com/orders?page={page}");
            client.get(url).send().await
        })
    });
    for result in futures::future::join_all(calls).await {
        match result {
            Ok(response) => println!("{}", response.status()),
            Err(error) => eprintln!("not fetched: {error}"), // QueueFull, a timeout, or the reqwest error
        }
    }
    Ok(())
}
```

`run` takes the future itself. Rust futures are lazy: the body of an `async`
block or `async fn` does not begin until Limitful admits the job and polls it
for the first time ([RS-001](./decisions.md#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters)).
That is why the request is built *inside* `async move { .. }`: a plain function
that merely returns a future — reqwest's `send()`, `tokio::spawn` — may already
do work when it is called, before admission. The ninth call waits for a slot;
once 8 run and 100 wait, the next concurrent call gets `Error::QueueFull`
immediately, because a full queue rejects by default. `max_queued` is
optional: leave it out and the queue holds 1,024 jobs, the portable default
([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)).
Set it to the backlog your service can afford.

## Which utility do I need?

| You need | Use |
| --- | --- |
| At most N operations in flight (DB connections, an API's concurrency limit) | [`RateController`](./rate-controller.md) |
| At most N starts per period (100 requests per second) | [`ThroughputController`](./throughput-controller.md) |
| A limit per runtime key (tenant, API key, IP) | [`DynamicGroupController`](./dynamic-group-controller.md) |
| A limit per known class (plan tier, endpoint family) | [`DynamicGroupController` keyed by an enum](./dynamic-group-controller.md#static-groups) |
| Identical concurrent calls answered by one call | [`wrap(f).share_job_by(key)`](./controller.md#coalesce-concurrent-identical-calls) |
| Many callers' items turned into one bulk call | [`AsyncAccumulator`](./async-accumulator.md), with [`weigh_by`](./weighted-async-accumulator.md) to close batches by tokens or bytes |
| Retry with backoff, without holding a slot while waiting | [`Retry`](./retry-decorator.md) |
| Recurring background loops | A `JoinSet` of tokio tasks over one controller ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)) |
| One operation over many inputs, bounded (fan-out) | `stream::iter(items).map(\|x\| limit.run(work(x))).buffer_unordered(n)` — [streams](./integrations.md#streams) |
| One limit shared by several processes | [`SynchronizationProvider`](./synchronization-provider.md), [Redis](./redis-synchronization.md) — v1.1 |
| A periodically refreshed value (health, lag, quota) | [`Probe`](./probe.md) — after v1 |

At 100 starts per second, ten-second calls can pile up to ~1,000 in flight:
throughput is not a concurrency bound. Combine both when you need both
([controller.md](./controller.md#compose-two-controllers)). A bare ceiling with
no queue, timeouts, or events is just a `tokio::sync::Semaphore`.

Limitful counts a start when it grants it, and the work of `run` begins when
its future is next polled. A `buffer_unordered` stream whose consumer is busy
between items does not poll, so jobs a `ThroughputController` granted one by
one begin together later. When the downstream limit must hold at the moment the
work begins, use `spawn`, or drive the stream from a task of its own
([streams](./integrations.md#streams)).

## What ships in v1

Limitful's value in Rust is admission: a bounded queue with timeouts by stage,
deadlines, priorities, live per-key groups, and an announced outcome for
every job. governor, tower, and backon do not give you that. v1 ships that core
and leaves the rest to crates you already use ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).

| Ships in v1 | Comes later | Not in Rust: use instead |
| --- | --- | --- |
| `RateController`, `ThroughputController`, `DynamicGroupController` | v1.1: `SynchronizationProvider`, `limitful-redis` | `ParallelWorkers`: a `JoinSet` of tokio tasks over a controller |
| Call coalescing: `wrap(f).share_job_by(key)` ([RS-021](./decisions.md#rs-021-how-does-rust-expose-call-coalescing)) | After v1: `AdaptiveCapacityPolicy`, `Probe`, `limitful-reqwest` | `GroupedRateController`: `DynamicGroupController` with an enum key |
| `AsyncAccumulator`, with `weigh_by` for weighted batches | | `DeferredRetryQueue`: `tokio::spawn` around `Retry` |
| `Retry`, events, snapshots | | |
| `limitful-tower`, `limitful-telemetry`, `limitful-opentelemetry` | | |

Pages for what comes later keep their design under a "Not in Rust v1" banner.
The shared record is
[D-245](../../decisions.md#d-245-rust-v1-ships-a-smaller-set-of-utilities).

## Two users, one surface

### Simple: limit the calls you already make

```rust
use limitful::{Error, RateController};

pub struct Payments {
    gateway: Gateway,
    limit: RateController,
}

impl Payments {
    pub fn new(gateway: Gateway) -> Result<Self, limitful::ConfigError> {
        Ok(Self {
            gateway,
            limit: RateController::builder(16).max_queued(500).build()?,
        })
    }

    pub async fn charge(&self, order: &Order) -> Result<Receipt, Error<GatewayError>> {
        self.limit.run(self.gateway.charge(order)).await
    }
}

// --- application types assumed by this example ---
pub struct Gateway;
pub struct Order;
pub struct Receipt;
#[derive(Debug, thiserror::Error)]
#[error("gateway error")]
pub struct GatewayError;
impl Gateway {
    async fn charge(&self, order: &Order) -> Result<Receipt, GatewayError> {
        todo!()
    }
}
```

### Advanced: the same controller, every seam

```rust
use limitful::{
    CancelStage, CancellationToken, ControllerEvent, Error, JobOptions, OutcomeClass, Overflow,
    RateController, Retry, Shutdown, StartDeadline, TimeoutStage,
};
use std::time::Duration;
use tokio::time::Instant;

pub async fn run_payments(
    gateway: Gateway,
    shutdown: CancellationToken,
    reconcile: &mut Vec<String>,
) -> anyhow::Result<()> {
    let limit = RateController::builder(32)
        .name("payments")
        .max_queued(2_000)
        .overflow(Overflow::Wait { max_waiting: 500 }) // callers wait outside a full queue, bounded
        .queue_wait_timeout(Duration::from_secs(2))
        .execution_timeout(Duration::from_secs(10))
        .graceful_shutdown_period(Duration::from_secs(20)) // running charges get this long at shutdown
        .on_event(|event| {
            if let ControllerEvent::JobRejected { reason, .. } = event {
                eprintln!("payment rejected: {reason:?}");
            }
        })
        .build()?;

    // One budget, several operations: wrap names them and deduplicates queued charges.
    let charge = limit
        .wrap(|order: Order| {
            let gateway = &gateway;
            async move { gateway.charge(&order).await } // sends order.idempotency_key downstream
        })
        .name("charge")
        .deduplicate_by(|order| order.idempotency_key.clone());

    // Retry only what is safe to repeat. Anything whose outcome is unknown is not retried.
    let retry = Retry::with_delay(Duration::from_millis(200)) // 3 attempts in total
        .classify(|error| match error {
            Error::Task(GatewayError::Unavailable) | Error::QueueFull | Error::WaitingRoomFull => {
                OutcomeClass::TransientFailure
            }
            _ => OutcomeClass::CallerError,
        });

    let order = Order {
        idempotency_key: "checkout-91".into(),
    };
    let options = JobOptions::new()
        .priority(2)
        .deadline(StartDeadline::at(
            Instant::now() + Duration::from_millis(500),
        )) // one start budget for all attempts
        .cancellation(shutdown.child_token()); // ends backoff at once; drops a running charge
    let outcome = retry
        .run_with(options, |attempt| {
            charge.call_with(order.clone(), attempt.job_options())
        })
        .await;
    match &outcome {
        Ok(receipt) => println!("charged: {}", receipt.id),
        // A retried call is a rejection only if no attempt started.
        Err(error) if error.is_rejection() => eprintln!("not sent to the gateway: {error}"),
        // A charge started and its answer never arrived: it may have succeeded.
        Err(error) if may_have_charged(error) => {
            reconcile.push(order.idempotency_key.clone()); // look it up by key; never charge again blindly
        }
        Err(error) => match last_failure(error) {
            Error::Task(GatewayError::Declined) => println!("card declined"),
            // What went wrong last, also when a deadline ended the retrying after it.
            last => eprintln!("charge failed: {last}"),
        },
    }

    limit.close(Shutdown::Drain);
    limit.closed().await;
    Ok(())
}

/// True when some attempt started and its answer never arrived. The failures of a retried call
/// arrive together in `RetryExhausted`, and a cancellation after a charge ran is `Executing`.
fn may_have_charged<E>(error: &Error<E>) -> bool {
    match error {
        Error::TimedOut {
            stage: TimeoutStage::Execution,
        }
        | Error::Cancelled {
            stage: CancelStage::Executing,
        } => true,
        // What ended a retry early (`ended_by`) never started, so only the attempts count.
        Error::RetryExhausted { errors, .. } => errors.iter().any(may_have_charged),
        _ => false,
    }
}

/// The failure of the last attempt of a retried call: the error itself, or the last of the
/// `errors` of `RetryExhausted`. A deadline or a closed controller that cut the retrying short is
/// not an attempt: it is in `ended_by`.
fn last_failure<E>(error: &Error<E>) -> &Error<E> {
    match error {
        Error::RetryExhausted { errors, .. } => errors.last().unwrap_or(error),
        other => other,
    }
}

// --- application types assumed by this example ---
pub struct Gateway;
#[derive(Clone)]
pub struct Order {
    pub idempotency_key: String,
}
pub struct Receipt {
    pub id: String,
}
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error("card declined")]
    Declined,
    #[error("gateway unavailable")]
    Unavailable,
}
impl Gateway {
    async fn charge(&self, order: &Order) -> Result<Receipt, GatewayError> {
        todo!()
    }
}
```

Builder options never change how work is submitted: the simple `charge` above
keeps calling `run` whatever the builder adds. Per-call needs grow in small,
explicit steps:

| You add | The call becomes |
| --- | --- |
| Builder options (queue, timeouts, overflow, shutdown period, events) | `limit.run(fut)` — unchanged |
| An id, priority, cost, deadline, or cancellation for one call | `limit.run_with(JobOptions, fut)` |
| A name or deduplication | `let op = limit.wrap(f).name(..)`, then `op.call(input)` / `op.call_with(input, JobOptions)` |
| Retry | `Retry::new().run(\|\| limit.run(..))`, or `.run_with(JobOptions, \|attempt\| ..)` for a cancellable retry |

## Runtime model

- **Work runs inline, in the task that awaits `run`.** Limitful decides *when*
  your future is first polled; it does not move it to another thread. No
  `Send`, no `'static`, no extra task ([RS-001](./decisions.md#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters)).
  `spawn` is the explicit exception: it runs the job as a tokio task
  (`Send + 'static`).
- **What Limitful controls is polling.** The first poll of your future is
  gated by admission, and dropping a job's future prevents any further polls.
  Limitful cannot undo work the future has already handed elsewhere: a task it
  spawned, a `spawn_blocking` closure, a request the server already received.
  So build the operation *inside* the job (`limit.run(async { .. })`), never
  pass a `JoinHandle` (`limit.run(tokio::spawn(..))` starts before admission
  and detaches on drop), and keep blocking work under the job by awaiting its
  `JoinHandle` inside it.
- **Concurrency is tokio's.** On the multi-threaded runtime, `spawn`ed and
  coalesced jobs run in parallel across threads; inline `run` jobs run in
  whatever tasks call them. CPU-bound work belongs in
  `tokio::task::spawn_blocking` or rayon, awaited inside a controller job if
  it needs a bound.
- **Cancelling stops the work**
  ([RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182),
  [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
  A fired `JobOptions::cancellation(token)`, `JobHandle::cancel()`, and
  dropping a `run` future (a `select!`, a `timeout`, an axum client
  disconnect) all do the same: queued work is removed; running work is dropped,
  never polled again, and its slot is released. A token or `cancel()` also
  answers `Err(Cancelled { stage })` at once. To let work finish when the
  caller leaves, `spawn` it and detach the handle. Whatever the work already
  handed elsewhere (a spawned task, `spawn_blocking`, a request already sent)
  can still complete.
- **Shutdown** can give running work time first:
  `graceful_shutdown_period(d)` on a builder
  ([lifecycle](./controller.md#lifecycle-and-shutdown)).
- **Timers follow tokio time** (`TokioClock`), so `#[tokio::test(start_paused = true)]`
  makes every timeout virtual. A late timer delays a start; it never starts
  early or bursts to catch up.
- **A job's timeouts run where the job runs.** A timer task on the runtime
  that awaits or spawned the job applies its deadline and stage timeouts.
  Another runtime that is idle, blocked or gone delays no timeout of it, so one
  controller can serve several runtimes; a job on an idle runtime does keep the
  slot it was granted. A job that needs a timer must be submitted from inside a
  runtime ([timers](./building-blocks.md#timers)).
- **Nothing runs before first use.** Builders spawn nothing. `Probe` and
  `RedisHealthcheck`, which come after v1, say `.spawn()` because they start tasks.
- **Asyncband is used privately.** Shared outcomes and `closed()` use
  [Apache Asyncband](./building-blocks.md)'s `completion`; slots, the queue,
  deadlines, timeouts, and shutdown are Limitful's own. No Asyncband type appears
  in the API, so its releases never break your code ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)).

## Conventions

| Topic | Rust convention | Decision |
| --- | --- | --- |
| Construction | `Type::builder(what defines it)` — the ceiling, the rate, or the work function, never two values you could swap — then named options, then a fallible `build()` → `Result<_, ConfigError>`; `.spawn()` for task-owning utilities. Bounds are always named (`.max_queued(n)`, `.max_active_groups(n)`, `.idle_time_to_live(d)`). `max_queued` defaults to 1,024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)), except that every dynamic group child policy states its own ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)); an unset `execution_timeout` means none. An option a utility cannot work without is required by the type: `build()` does not compile until it is set ([D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time)). An `Undecided` option has a safe meaning when omitted or uses the spec's candidate; each options table says which | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Errors and outcomes | `Result<T, limitful::Error<E>>`; your error is `Error::Task(E)`; match on `QueueFull`, `TimedOut { stage }`, `Cancelled { stage }`, … `?` converts `Error<E>` into `anyhow::Error` or `Box<dyn Error>` when `E` is a `std::error::Error`; a boxed or `anyhow` `E` needs [a small function of your own](./controller.md#when-your-error-is-boxed-or-anyhowerror) | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Cancellation | `CancellationToken` in `JobOptions`, or drop the future: queued work is removed, running work is dropped (D-248); `spawn` and detach to let it finish | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Deadlines | `JobOptions::deadline(StartDeadline::within(d) \| ::at(instant))` bounds the *start*; `within` is measured from each submission, `at` is one absolute instant; controller stage timeouts are builder options, never a bare `timeout` | [controller.md](./controller.md#cancellation-and-deadlines) |
| Lifecycle | `close(Shutdown::Drain \| Shutdown::CancelPending)` is sync; repeating a mode is harmless, and a later `CancelPending` escalates a drain ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)); `closed().await` waits; `graceful_shutdown_period` bounds running work; bound the wait with `tokio::time::timeout` | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Time | `Clock` trait; `TokioClock` default; `ManualClock` for exact stepping | [RS-015](./decisions.md#rs-015-how-is-time-injected-and-tested) |
| Events | Typed `#[non_exhaustive]` enums to `Fn(&Event)` listeners: `on_event` on the builder, `subscribe` → RAII `Subscription`; each thread calls the listeners for what it did, so calls may overlap and events may arrive out of order ([D-268](../../decisions.md#d-268-rust-calls-listeners-on-the-thread-that-committed-the-event)); listener panics are isolated. Field names are the TypeScript names in `snake_case`: controller events carry `controller_id`, `job_id`, and a monotonic `occurred_at`; durations are `Duration`, so `queuedForMs` is `queued_for` | [RS-010](./decisions.md#rs-010-how-are-events-delivered) |
| Composition | Retry outside, controllers inside, by plain nesting; order is visible in code | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Adapters | Separate `limitful-*` crates over the public API | [RS-014](./decisions.md#rs-014-how-are-adapters-packaged) |
| Building blocks | Asyncband inside core only; the public API names its own types and tokio-util's `CancellationToken` | [RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block) |
| Effect-TS | Typed errors, schedules, handles, test clocks — in plain Rust, no effect system | [RS-016](./decisions.md#rs-016-which-effect-ts-ideas-translate-to-rust) |

## Pages

| Page | Native direction in one line |
| --- | --- |
| [controller.md](./controller.md) | `run(future)` inline, `wrap` for reuse, `spawn` for detached work, one sealed `Controller` trait |
| [rate-controller.md](./rate-controller.md) | A bounded queue in front of N in-flight futures |
| [throughput-controller.md](./throughput-controller.md) | `builder(limit, per, strategy)`; one timer per runtime in use, lazy credit math |
| [dynamic-group-controller.md](./dynamic-group-controller.md) | Runtime keys, bounded children, `GroupPolicy::rate`/`throughput`; an enum key for fixed classes |
| [retry-decorator.md](./retry-decorator.md) | A reusable `Retry` policy runs a closure outside the controller |
| [async-accumulator.md](./async-accumulator.md) | `submit(item).await` from any task; one batch call per batch |
| [weighted-async-accumulator.md](./weighted-async-accumulator.md) | The same accumulator with `weigh_by`: batches closed by weight (tokens, bytes) |
| [adaptive-capacity-policy.md](./adaptive-capacity-policy.md) | *After v1.* A pure reducer `Fn(&S, &AdaptiveSample) -> (S, CapacityProposal)` |
| [probe.md](./probe.md) | *After v1.* A refreshed value published through `tokio::sync::watch` |
| [synchronization-provider.md](./synchronization-provider.md) | *v1.1.* A `dyn`-compatible trait (`mode`, `capabilities(scope)`, `claim`, `release`, `health`); `scope(name)` on Limitful's providers, `SynchronizationScope::new` for your own |
| [redis-synchronization.md](./redis-synchronization.md) | *v1.1.* `limitful-redis` over your `ConnectionManager` |
| [observability.md](./observability.md) | Events, snapshots, `limitful-telemetry` and OpenTelemetry crates |
| [building-blocks.md](./building-blocks.md) | For contributors: what carries each guarantee in the crate, and where Asyncband is used |
| [integrations.md](./integrations.md) | axum, tonic, tower, streams, deadpool, metrics, tracing, OpenTelemetry; reqwest and redis after v1 |
| [testing.md](./testing.md) | Paused tokio time, `ManualClock`, latches instead of sleeps |
| [decisions.md](./decisions.md) · [research.md](./research.md) · [dx-review.md](./dx-review.md) | Why it looks like this |

## Naming across languages

Concept names never change; casing follows Rust. A row with a decision link is
a deliberate Rust deviation or a Rust-only shape; a dash means the contract
name is used as is.

| Concept | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Create a controller | `createRateController({ concurrency, maxQueued })` | `RateController.Create(fn, concurrency)`, `RateLimiter.Create(..)` | `RateController::builder(concurrency).max_queued(n).build()?` — one cheap `Clone` handle | [RS-002](./decisions.md#rs-002-one-controller-handle-or-a-controller-plus-a-shared-limiter), [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Start-rate controller | `createThroughputController({ limit, per, strategy })` | `ThroughputController` | `ThroughputController::builder(limit, per, strategy).max_queued(n).build()?` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Smooth pacing | `smooth: true` | — | `pacing(Pacing::Smooth)` (booleans become enums) | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Submit one job | — (call the wrapper) | `RunAsync(input, ct)` | `controller.run(future)` | [RS-001](./decisions.md#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters) |
| Bind a function | `controller.wrap(task, { name, deduplicateBy })` | `limiter.Wrap(fn, name)` | `controller.wrap(f).name(..).deduplicate_by(..)` → `Controlled`, then `.call(input)` | [RS-003](./decisions.md#rs-003-how-does-work-receive-its-input) |
| Coalesce identical calls | — (D-244, not yet in this binding) | — (D-244, not yet in this binding) | `controller.wrap(f).share_job_by(key)` → `Coalesced`; `.call(input)` → `Result<T, Error<Arc<E>>>` | [RS-021](./decisions.md#rs-021-how-does-rust-expose-call-coalescing) |
| Detached job (Rust only) | — | — | `controller.spawn(future)` → `JobHandle` | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Application input | One readonly object | One reference-type input | Captured by the future; `wrap` takes one `I` (a tuple or struct for several) | [RS-003](./decisions.md#rs-003-how-does-work-receive-its-input) |
| Per-call envelope | `CallOptions` (second argument) | `JobOptions` | `JobOptions` (`id`, `priority`, `cost`, `deadline`, `cancellation`) via `run_with(options, future)` | — |
| Caller cancellation | `signal: AbortSignal` | `CancellationToken` | `JobOptions::cancellation(CancellationToken)`, or drop the future; running work is dropped | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Latest start (deadline) | `startDeadline` | `Deadline = StartDeadline.Within(..)` | `JobOptions::deadline(StartDeadline::within(d))` or `::at(instant)` | — |
| Queue full | `queue-full` | `QueueFullError` | `Error::QueueFull` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Waiting room full | `waiting-room-full` | `WaitingRoomFullError` | `Error::WaitingRoomFull` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Deadline unreachable | `deadline-unreachable` | `DeadlineUnreachableError` | `Error::DeadlineUnreachable` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Timed out, with stage | `timed-out` + `stage` | `TimedOutError(Stage)` | `Error::TimedOut { stage: TimeoutStage::{PreAdmission, QueueWait, Execution} }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Cancelled, with stage | `cancelled` + `stage` | `CancelledError(Stage)` | `Error::Cancelled { stage: CancelStage::{PreAdmission, Queued, Executing} }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Already queued | `already-queued` | `AlreadyQueuedError` | `Error::AlreadyQueued { key }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Invalid job options | `invalid-call-options` | `InvalidJobOptionsError` | `Error::InvalidJobOptions { reason }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Closed | `controller-closed` | `CancelledError(Shutdown)` | `Error::Closed` (the contract's `Closed` spelling, used everywhere) | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Task failure | `task-threw` with `cause` | `TaskFailedError(Cause)` | `Error::Task(E)` — your error, typed | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Retry exhausted | `RetryExhaustedError` | aggregated error | `Error::RetryExhausted { errors, ended_by }`: one error per attempt, oldest first, and what ended it early | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Whole-batch failure (accumulators) | — | — | `Error::BatchFailed { batch_id, error: Arc<E> }`; a per-item failure stays `Task(E)` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Overflow | `{ type: "reject" }`, `{ type: "wait", maxWaiting }` | `Overflow` | `Overflow::Reject` (default), `Overflow::Wait { max_waiting }`, `Overflow::UnboundedWait` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Shutdown modes | `close({ mode: "drain" \| "cancel-pending" })` | `StopAsync(mode)`, `DisposeAsync()` | `close(Shutdown::Drain \| Shutdown::CancelPending)`, then `closed().await` | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Advisory queries | `canStartNow`, `estimateStart` → `startsIn` | `CanStartNow`, `EstimatedStartAt` | `can_start_now(&opts)`, `estimated_start_at(&opts)` → `Option<StartEstimate>` with `starts_in()` | — |
| Snapshot | `snapshot()` | `Snapshot()` | `snapshot()` → an owned struct | — |
| Events | `subscribe(listener)` → unsubscribe function | .NET events | `on_event(..)` on the builder, `subscribe(..)` → `Subscription`; fields `controller_id`, `job_id`, `occurred_at` | [RS-010](./decisions.md#rs-010-how-are-events-delivered) |
| Clock and test clock | `clock` | `TimeProvider` | `clock(impl Clock)`; `TokioClock` default (paused tokio time in tests), `ManualClock` for exact steps | [RS-015](./decisions.md#rs-015-how-is-time-injected-and-tested) |
| Durations | branded `Duration` (milliseconds) | `TimeSpan` | `std::time::Duration`; instants are `tokio::time::Instant`; `*Ms` names drop the suffix | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Static group routing | `groupBy(input)` on the controller | `GroupBy` | A `DynamicGroupController` keyed by an enum; the caller names the group: `groups.run(group, future)` | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group), [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Unmatched static group | `unmatched: { type: "use-group" }` | default group | None: an enum key has no unmatched value, so it is a compile error | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Global ceiling | `globalConcurrency` | `GlobalConcurrency` | `global_concurrency(n)` | — |
| Dynamic group policy | `configureGroup` → `{ limit, per? }`; `unknownGroup: { type: "reject" }` | `RateGroupOptions` / `ThroughputGroupOptions` | `DynamicGroupController::builder(configure_group).idle_time_to_live(d).max_active_groups(n)`; `configure_group` → `GroupPolicy::rate(concurrency)`, `GroupPolicy::throughput(limit, per, strategy)`, or `GroupPolicy::reject()` | [RS-017](./decisions.md#rs-017-how-does-work-choose-a-group) |
| Awaited retry | `withRetry(fn, { attempts, delay })` | RetryDecorator | `Retry::new().attempts(n).run(\|\| ..)`; `run_with(JobOptions, \|attempt\| ..)` for a cancellable retry | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Deferred retry | `createDeferredRetryQueue` | — | None: `tokio::spawn` around `Retry::run` | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Accumulator | `createAsyncAccumulator`, `createWeightedAsyncAccumulator` | — | `AsyncAccumulator::builder(batch)`; weighted: `.weigh_by(weight, max_batch_weight, over_max)` on the same builder | [RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators), [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Accumulator submit | `submit(item)` | — | `submit(item)` / `submit_with(item, JobOptions)` → `Submit<T, E>` future | — |
| Weighted over-max policy | `overMax: { type: "reject" \| "run-alone" }` | Strict, Flexible | `OverMaxPolicy::Reject`, `OverMaxPolicy::RunAlone` | — |
| ParallelWorkers | omitted (D-216) | `ParallelWorkers` | None: a `JoinSet` of tokio tasks over a controller | [RS-022](./decisions.md#rs-022-what-ships-in-rust-v1) |
| Rate worker sampler | — | worker-count sampler | `concurrency_sampler` (effective concurrency ≤ `N`) | [RS-011](./decisions.md#rs-011-does-rust-keep-parallelworkers) |
| Probe | `createProbe(read, { every, freshFor, timeout })`, `ProbeScheduler` | `Probe`, `ProbeFactory` | `Probe::builder(read, every).fresh_for(d).refresh_timeout(d).spawn()?`; `watch()` for values; `ProbeScheduler` | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) (`timeout` → `refresh_timeout`, as in Go and Python) |
| Adaptive capacity | reducer, `createDefaultOverclockPolicy` | delegate, preset | `AdaptiveCapacityPolicy::from_fn(initial, reducer)`, `DefaultOverclockPolicy::builder(maximum)` | — |
| Fan-out over many inputs | `controller.map` (proposed in review) | `SelectControlled` | `stream::iter(items).map(\|x\| controller.run(work(x))).buffer_unordered(n)` — no helper | [RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators) |
| Shared contract | `Controller` interface | `ILimitfulController` | sealed `Controller` trait | [RS-018](./decisions.md#rs-018-is-the-shared-controller-contract-a-rust-trait) |
| SynchronizationProvider | `SynchronizationProvider`, `scope(name)` | `SynchronizationProvider` | trait `SynchronizationProvider`; `provider.scope(name)` → `SynchronizationScope`; `.synchronization(scope)` on a builder | — |
| Redis | `createRedisHealthcheck`, `createRedisSynchronization`, `createLooseRedisSynchronization` | `RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization` | `RedisHealthcheck::builder(adapter).key_prefix(..).heartbeat_every(d).stale_after(d).spawn()?`, `RedisSynchronization::builder(adapter, &health).build()?`, `LooseRedisSynchronization::builder(&health)` (crate `limitful-redis`) | [RS-014](./decisions.md#rs-014-how-are-adapters-packaged) |

## Siblings

The same dozen operations in the three v1 proposals. The Go and Python cells
are copied from those proposals' own READMEs as of this revision
([Go](../../go/v1/README.md), [Python](../../python/v1/README.md)); behavior is
identical, only the spelling is native.

| Operation | Rust | Go | Python |
| --- | --- | --- | --- |
| Create a controller | `RateController::builder(8).max_queued(100).build()?` | `limitful.NewRateController(8, limitful.WithMaxQueued(100))` | `RateController(8, max_queued=100)` |
| Run one job | `limit.run(async { .. }).await` | `c.Do(ctx, fn)`; `limitful.Call(ctx, c, fn)` for a value | `await controller.run(fn, *args)` |
| Wrap a function | `limit.wrap(f).name("charge")`, then `.call(input)` | `limitful.Wrap(limitful.Named(c, "charge"), fn)` | `controller.wrap(fn, name="charge")` or `@controller.wrap(...)` |
| Per-call job options | `limit.run_with(JobOptions::new().priority(5).deadline(StartDeadline::within(d)), fut)` | `c.DoWith(ctx, limitful.JobOptions{Priority: 5, Deadline: t}, fn)`; `CallWith` for a value | `await controller.run(fn, x, priority=5, deadline=0.5)` |
| Match an error | `match` on `Err(Error::QueueFull)`, `Err(Error::Task(e))`, … | `errors.Is(err, limitful.ErrQueueFull)`; `errors.AsType[*limitful.TaskError](err)` | `except QueueFullError:`, or `match await capture(...)` |
| Retry | `Retry::with_delay(d).attempts(3).run(\|\| limit.run(..))` | `limitful.Retry(ctx, fn, limitful.WithAttempts(3), limitful.WithDelay(d))` | `@limitful.retry(attempts=3, delay=0.2)` above `wrap` |
| Close | `limit.close(Shutdown::Drain)` (returns at once), then `limit.closed().await` to wait | `c.Close(limitful.Drain)` (blocks until drained); `<-c.Done()` for other goroutines | `await controller.aclose(mode="drain")` (waits), or `async with` |
| Subscribe to events | `limit.subscribe(\|event\| ..)` → `Subscription` | `sub := c.Subscribe(64)`; `defer sub.Stop()`, or `limitful.WithObserver(fn)` | `with controller.subscribe(listener):` |
| Snapshot | `limit.snapshot()` | `c.Snapshot()` | `controller.snapshot()` |
| Test clock | `#[tokio::test(start_paused = true)]`, or `.clock(ManualClock::new())` | `synctest.Test(t, ..)`, or `limitful.WithClock(limitfultest.NewManualClock(t0))`, then `clock.Advance(d)` | `clock=ManualClock()`, then `await clock.advance(seconds)` |
| Accumulator submit | `acc.submit(item).await` | `a.Submit(ctx, item)`; `a.Enqueue(ctx, item)` for a receipt | `await acc.submit(item)` |
| Fan-out over many inputs | No library API: the standard combinator `stream::iter(items).map(\|x\| limit.run(work(x))).buffer_unordered(n)` | Library API: `for r := range limitful.Map(ctx, c, 16, inputs, fn)` over an `iter.Seq`, yielding `MapResult[I, O]` ([channels.md](../../go/v1/channels.md#fan-out-over-many-inputs)) | Library API: `async with controller.map(fn, items) as results:` |

Same behavior, three idioms: Rust passes a lazy future and returns
`Result<T, Error<E>>`; Go passes a function and a `context.Context` and returns
`error`; Python passes a coroutine function and raises. Only Python ships a
fan-out helper. Rust's is the standard `buffer_unordered` combinator
([RS-012](./decisions.md#rs-012-do-the-accumulators-survive-stream-combinators)),
and Go's is the exported `limitful.Map` over an `iter.Seq`. Closing differs only
in where the wait sits: Rust separates "stop admitting" (`close`) from "wait"
(`closed().await`), Go's `Close` blocks, and Python's `aclose` is awaited.
