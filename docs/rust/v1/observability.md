# Observability

Every Limitful utility exposes **events** (push, typed, raw) and **snapshots**
(pull, immutable values). Core has no logging, metrics, or tracing dependency
and never logs on your behalf; the `limitful-telemetry` crate (`tracing` and
`metrics` features) and `limitful-opentelemetry` turn events and snapshots into telemetry
([RS-010](./decisions.md#rs-010-how-are-events-delivered),
[RS-014](./decisions.md#rs-014-how-are-adapters-packaged)). Semantics:
[observability spec](../../subsystems/observability.md).

## Listen to events

```rust
use limitful::{ControllerEvent, JobOutcome, RateController};

pub fn build() -> Result<RateController, limitful::ConfigError> {
    RateController::builder(16)
        .name("payments")
        .max_queued(1_000)
        // on_event sees every event from the first one.
        .on_event(|event| {
            if let ControllerEvent::JobFinished {
                job_id,
                outcome: JobOutcome::TimedOut { stage },
                ..
            } = event
            {
                eprintln!("payment {job_id} timed out during {stage:?}");
            }
        })
        .build()
}

pub fn later(limit: &RateController) {
    // subscribe attaches at runtime; dropping the Subscription detaches it.
    let subscription = limit.subscribe(|event| println!("{event:?}"));
    drop(subscription);
}
```

`on_event` may be called several times: every listener stays attached, and
they are called in the order they were added. The same holds for
`Retry::on_event`.

## Delivery guarantees

- **Each thread delivers what it did.** A state change queues its events for
  the thread that made it, and that thread calls your listeners **after**
  releasing every internal lock, before its call returns. Nobody delivers for
  another thread, so a slow listener holds only the threads whose events it is
  given, and no queue grows behind it.
- **Timer tasks call listeners too.** A controller calls them on its own
  [timer tasks](./controller.md#timeouts-and-deadlines) for what a task did: a
  timed start, a timeout, a sample. While a listener runs there, that task
  times nothing. Other jobs' timed starts and timeouts on that runtime are then
  late, until the listener returns or another submission, completion or
  departure applies them. A slow listener on a timer task also occupies a
  runtime worker.
- **No ordering promise, and concurrent calls.** Listeners of one utility may
  run on several threads at once, and events can arrive out of order, also two
  events of one job. Write listeners that tolerate both: count, do not assume
  that `JobQueued` came before `JobStarted`, and order by what an event says,
  not by when it arrives. TypeScript differs: there calls never overlap and
  follow commit order
  ([D-268](../../decisions.md#d-268-rust-calls-listeners-on-the-thread-that-committed-the-event)).
  On a `current_thread` runtime with no other threads (every `#[tokio::test]`)
  nothing runs concurrently.
- **A start is announced before the job runs.** A job that had to wait, in the
  queue or for room outside it, runs only after its own start has been
  announced, also when something polls it before. It is woken as soon as that
  has happened, before the other events of the same change, so a slow listener
  of the job before it does not keep it asleep. When one change lets several
  jobs start, each also waits for the start announcements ahead of its own. A
  job that is admitted at once never waited: its `JobStarted` is delivered
  before the submitting call returns. Only a submission made inside a listener
  returns first, and its job may run before the events of that call are
  delivered. The job counts as running from its start, so the time the
  listeners take counts against `execution_timeout`: one that outlasts it ends
  the job as `TimedOut { stage: Execution }` before its work was ever polled.
- **Re-entrant calls are safe.** A listener may call back into the utility —
  `snapshot()`, `run`, `close` — without deadlock: no lock is held while it
  runs, and the events its own call produces are delivered after it returns,
  never recursively. Do not block inside a listener until something that your
  own call set off in the same utility has happened (a job it let start,
  `closed()`): that waits for the listener to return.
- **Payloads.** Controller, accumulator, probe, and synchronization
  events are owned `'static` values (`Clone`): nothing in them is a live view
  of internal state, and you can send them to another task as they are.
  `RetryEvent<'_, E>` is the exception: it
  borrows your error (`&Error<E>`) so `E` need not be `Clone`. Convert them to
  an owned summary inside the listener before sending it anywhere
  ([retry-decorator.md](./retry-decorator.md#observability)).
- **Panics.** Each listener call runs under `catch_unwind`: with the default
  `panic = "unwind"`, a panicking listener never affects the job, the utility,
  or other listeners, and is counted in `snapshot().listener_panics`. That
  also holds when the value it panicked with panics again while it is dropped.
  With `panic = "abort"` in your profile, a listener panic aborts the process,
  as any panic does.
- **Detaching.** Once its `Subscription` is dropped a listener is not called
  again, also not for events committed earlier that are still waiting for
  delivery. Only a call that another thread has already begun, or is just
  beginning, still completes.
- **Shutdown.** `closed()` resolves after every listener has been called for
  every event up to the `Closed` state change, whichever thread delivers
  them, so a `main` that returns after `closed().await` has lost nothing. A
  listener must therefore never block on `closed()` itself.
- **Ownership.** A listener that owns a handle to its own utility keeps that
  utility alive, and the utility keeps the listener, also after `close`: the
  two are never freed. Drop the `Subscription` when you are done, or let the
  listener own a channel or a `Weak` of your own state instead of the handle.
- Keep listeners cheap and non-blocking: a slow listener holds up the calls
  whose events it is given, and on a timer task the controller's timers. Hand slow work to a channel
  ([below](#forward-events-to-an-async-consumer)).
- With no listeners, no event payload is built.
- Events never replace a caller's result.

## Controller events

All three controllers, and a dynamic group's children, emit `ControllerEvent` (`#[non_exhaustive]`). Every
`ControllerEvent` variant carries `controller_id` (the builder `name`) and
`occurred_at` (the controller clock's `tokio::time::Instant`), and the methods
`event.controller_id()` and `event.occurred_at()` read them from any variant,
also from one a later version adds; `ProbeEvent`
carries `probe_id` and `occurred_at` too, while accumulator and
synchronization events carry only their own fields. `occurred_at` is
monotonic and follows paused test time; an exporter that needs wall-clock time
stamps `SystemTime::now()` in its listener, which runs right after the commit. Field names are the TypeScript names in `snake_case`; durations are
`Duration`, so TypeScript's `queuedForMs`/`durationMs` drop the unit suffix
(`queued_for`, `duration`)
([RS-010](./decisions.md#rs-010-how-are-events-delivered)).

| Variant | When | Key fields |
| --- | --- | --- |
| `JobQueued` | A job had to wait in the queue. A job admitted at once emits only `JobStarted` | `task_name: Option<_>`, `group: Option<Arc<str>>` (the key's `Display` form), `job_id`, `queue_depth` |
| `JobStarted` | A job was admitted and started | `queued_for` |
| `JobFinished` | A job reached its terminal outcome | `outcome: JobOutcome`, `duration` |
| `JobRejected` | Admission failed; nothing ran | `reason: RejectReason` |
| `CallCoalesced` | A [coalesced call](./controller.md#coalesce-concurrent-identical-calls) attached to a queued or running job instead of starting one ([D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls)) | `task_name`, `group`, `job_id` of the shared job, `caller_id` of the joining caller |
| `CreditsSpent` | Throughput: cost spent at launch | `group` (for a throughput group of a `DynamicGroupController`), `cost`, `remaining` |
| `EligibilityDelayed` | Throughput: the next start must wait | `group` (likewise), `until` |
| `QuotaAdjusted`, `ConfigurationUpdated` | Throughput: quota or live update | `balance`; generations |
| `EffectiveConcurrencyChanged` | The sampler moved capacity | `from`, `to`, `reason` |
| `GroupCreated`, `GroupEvicted`, `GroupCapacityReached` | Dynamic groups | `group`, `policy`, `idle_for`, `active_groups` |
| `ControllerStateChanged` | Lifecycle: `Created → Running → Draining/Cancelling → Closed`; `Draining → Cancelling` when `CancelPending` escalates a drain ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)) | `from`, `to` |
| `Sample` | Periodic sample (when sampling is configured) | `queued`, `in_flight` |

`JobOutcome` is `Succeeded`, `Failed`, `Cancelled { stage, cause }`,
`TimedOut { stage }`, or `Panicked`; `cause` tells a caller's cancellation
(`CancelCause::Caller`) from a shutdown (`CancelCause::Shutdown`, from either
mode).

| Utility | Event enum | Delivered via |
| --- | --- | --- |
| `AsyncAccumulator` | `AccumulatorEvent` (`BatchStarted`, `BatchFinished`, `BatchExceeded`, `MaxBatch`, `ItemFinished`, `ItemRejected`, `CompensationFailed`). There is no periodic `Sample` in v1: the spec's sample interval is [not decided](../../subsystems/observability.md#open-items), so read `snapshot()` on your own schedule | `on_event`, `subscribe` |
| `Retry` | `RetryEvent<'_, E>` (`AttemptFailed`, `Succeeded`, `Exhausted`, `Stopped`) — borrows the error | `on_event` |
| `Probe` (after v1) | `ProbeEvent` (`Refreshed`, `RefreshFailed`, `BecameStale`) | `on_event` (builder), `subscribe` (live handle) |
| Synchronization providers (v1.1) | `SynchronizationEvent` (`Degraded`, `Recovered`, `MembershipChanged`, `PeerEvicted`) | `subscribe` on the provider |

The exact portable event payloads are still an
[open item](../../subsystems/observability.md#open-items); these are the Rust
proposal.

## Snapshots

```rust
use limitful::{ControllerState, RateController};

pub fn readiness(limit: &RateController) -> bool {
    let s = limit.snapshot(); // a value: holding it locks nothing and never changes
    s.state == ControllerState::Running && s.queued < 900
}
```

| Snapshot | Highlights |
| --- | --- |
| `RateSnapshot` | `state`, `concurrency`, `effective_concurrency`, `in_flight`, `queued`, `waiting_for_queue`, `totals`, `listener_panics`, `sampler_panics` |
| `ThroughputSnapshot` | `state`, `limit`, `per`, `strategy`, `credits_available`, `quota_balance: Option<u32>`, `next_eligible_in: Option<Duration>`, `in_flight`, `queued`, `waiting_for_queue`, `generation`, `totals`, `listener_panics` |
| `DynamicSnapshot` | `state`, `active_groups`, `rate_groups`, `throughput_groups`, `high_water_mark`, `evictions`, `refusals`, `exposure`, `listener_panics` — never a list of keys |
| `GroupSnapshot` | `concurrency: Option<usize>` (`None` for a throughput group or a key with no group), `in_flight`, `queued`, `waiting_for_queue`, `listener_panics` (of the whole controller) |
| `AccumulatorSnapshot` | `waiting` (callers waiting for queue room), `queued`, `queued_weight: Option<u64>`, `current_batch_size`, `current_batch_weight: Option<u32>` (both weights are `None` without `weigh_by`), `in_flight_batches`, `listener_panics` |
| `ProbeSnapshot<T>` (after v1) | `value`, `last_successful_at`, `last_attempt_at`, `last_failure`, `is_fresh`, `generation` |

## tracing

Inline `run` executes your future **inside the caller's span**, so the usual
`#[tracing::instrument]` on the function is the outer span. Create the inner
span inside the job, so it is created only once the job is admitted:

```rust
use limitful::{Error, RateController};
use tracing::Instrument;

#[tracing::instrument(skip(limit, db))]
pub async fn load_invoice(
    limit: &RateController,
    db: &Db,
    id: u64,
) -> Result<Invoice, Error<DbError>> {
    limit
        .run(async {
            // Created at the first poll, after admission, while "load_invoice" is
            // entered: a child of it whose lifetime is execution only.
            let query = tracing::info_span!("db.query");
            db.invoice(id).instrument(query).await
        })
        .await
}

// --- application types assumed by this example ---
pub struct Db;
pub struct Invoice;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn invoice(&self, id: u64) -> Result<Invoice, DbError> {
        todo!()
    }
}
```

The time inside `load_invoice` before `db.query` begins is the admission wait.
Creating `db.query` outside the job (`limit.run(fut.instrument(span))`) would
start its clock before admission and include queueing.

`limitful-telemetry` with its `tracing` feature turns **controller** events into
`tracing` events under the `limitful` target (`queued_for_seconds`,
`duration_seconds`, `outcome`, `reason` as fields); you install the subscriber.
The group events of a `DynamicGroupController` are covered too. Accumulator, probe,
and synchronization events have no adapter entry point yet: write the listener yourself, as below.

- **Durations are numbers.** Every duration is an `f64` of seconds in a field
  whose name ends in `_seconds`, so a log backend can compare and average it.
- **Every event is a root event**, recorded outside any span. An event is
  delivered on the thread that caused it
  ([delivery guarantees](#delivery-guarantees)), which is often another job's
  task: when one request's job ends and admits the next, the ending request
  delivers the other job's `job started`. Recorded in the current span, it
  would land in the wrong request's trace
  ([D-092](../../decisions.md#d-092-user-traces-pass-through-cleanly-library-spans-are-targeted)).
  Find a job's events by `job_id`.

```rust
use limitful::{ControllerEvent, RateController};

pub fn trace_events(limit: &RateController) {
    limit
        .subscribe(limitful_telemetry::tracing::controller_listener())
        .detach();

    // The same idea by hand, for the fields you care about. `parent: None` makes a root event:
    // the span entered here may belong to another request.
    limit
        .subscribe(|event| match event {
            ControllerEvent::JobStarted { controller_id, job_id, queued_for, .. } => {
                tracing::debug!(target: "limitful", parent: None, %controller_id, %job_id, queued_for_seconds = queued_for.as_secs_f64(), "job started");
            }
            ControllerEvent::JobRejected { controller_id, reason, .. } => {
                tracing::warn!(target: "limitful", parent: None, %controller_id, ?reason, "job rejected");
            }
            _ => {}
        })
        .detach();
}
```

## metrics

```rust
use limitful::{ControllerEvent, RateController};
use std::time::Duration;

pub fn export(limit: RateController) -> tokio::task::JoinHandle<()> {
    // Counters and histograms from events:
    limit
        .subscribe(limitful_telemetry::metrics::controller_listener("payments"))
        .detach();

    // Gauges from snapshots, on your own schedule, until the controller closes:
    tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_secs(10));
        let closed = limit.closed();
        tokio::pin!(closed);
        loop {
            tokio::select! {
                () = &mut closed => break, // the loop ends once the controller has closed
                _ = every.tick() => limitful_telemetry::metrics::record_rate_snapshot("payments", &limit.snapshot()),
            }
        }
        // A gauge keeps its last value: leave the closed controller's, not what the last tick saw.
        limitful_telemetry::metrics::record_rate_snapshot("payments", &limit.snapshot());
    })
}

pub fn by_hand(limit: &RateController) -> limitful::Subscription {
    limit.subscribe(|event| match event {
        ControllerEvent::JobStarted { queued_for, .. } => {
            metrics::histogram!("payments.queue_wait_seconds").record(queued_for.as_secs_f64())
        }
        ControllerEvent::JobRejected { reason, .. } => {
            metrics::counter!("payments.rejected", "reason" => format!("{reason:?}")).increment(1)
        }
        _ => {}
    })
}
```

`limitful-telemetry`'s `metrics` feature names: `limitful_jobs_started_total`, `limitful_jobs_finished_total{outcome}`,
`limitful_jobs_rejected_total{reason}`, `limitful_queue_wait_seconds`,
`limitful_job_seconds`, gauges `limitful_in_flight`, `limitful_queued`,
`limitful_effective_concurrency`, each with a `component` label. They cover
controllers (events) and `RateSnapshot` (gauges) only. A `metrics` gauge keeps
the value it was last set to, which is why the loop above records once more
after the controller has closed: `limitful_in_flight` and `limitful_queued` end
at 0, and `limitful_effective_concurrency` keeps the capacity the controller
had.

The loop owns a handle, and a handle keeps a controller alive. It ends when the
controller has closed, not when you drop your own handles: a controller that
is dropped and never closed lives on in the loop, which goes on recording it.
Close the controller, or abort the returned `JoinHandle`.

A gauge holds one value for each `component`, so the last snapshot recorded
under a `component` wins. Two controllers that share one would overwrite each
other's gauges, while their counters and histograms, which come from events,
add up. Give each controller a `component` of its own.

Hand-written listeners
on these pages use your application's own names (`payments.queue_wait_seconds`);
the `metrics` Prometheus exporter renders the dots as underscores. Portable
naming conventions are an [open item](../../subsystems/observability.md#open-items).

### Adapter entry points

| Function | Signature | What it does |
| --- | --- | --- |
| `limitful_telemetry::tracing::controller_listener()` | `-> impl Fn(&ControllerEvent) + Send + Sync + 'static` | One root `tracing` event per controller event, target `limitful` |
| `limitful_telemetry::metrics::controller_listener(component)` | `(component: &str) -> impl Fn(&ControllerEvent) + Send + Sync + 'static` | Counters and histograms labelled `component`; the closure owns the label |
| `limitful_telemetry::metrics::record_rate_snapshot(component, snapshot)` | `(component: &str, snapshot: &RateSnapshot)` | Sets the gauges once; call it on your own schedule |
| `ControllerMetrics::new(meter)` | `(meter: &opentelemetry::metrics::Meter) -> ControllerMetrics`, then `.attributes(..)`, `.allow_task_names(..)` | Creates the instruments once |
| `ControllerMetrics::listener()` | `(&self) -> impl Fn(&ControllerEvent) + Send + Sync + 'static` | Records counters and histograms; captures the meter, attributes, and allow-list |
| `ControllerMetrics::observe_rate(limit)` | `(&self, limit: &RateController) -> Subscription` | Adds the controller to observable gauges that read `limit.snapshot()` when the SDK collects; dropping the `Subscription` takes it out again |

Pass any listener to `subscribe` (returns a `Subscription`) or `on_event`;
both adapters can be attached to one controller. An adapter of your own that
registers something besides a listener returns `Subscription::new(on_drop)`:
`on_drop` runs once when the `Subscription` is dropped, and never after
`detach()`.

## OpenTelemetry

```rust
use limitful::RateController;
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry::KeyValue;

pub fn instrument(limit: &RateController) {
    let meter = opentelemetry::global::meter("payments-service");
    let metrics = ControllerMetrics::new(&meter)
        .attributes([KeyValue::new("component", "payments")])
        .allow_task_names(["charge", "refund"]); // only these wrapper names become attribute values

    limit.subscribe(metrics.listener()).detach(); // counters and histograms
    // Observable gauges read snapshot() on collection. Detached, they keep `limit` alive at least until it
    // has closed.
    metrics.observe_rate(limit).detach();
}
```

You configure the OpenTelemetry SDK and exporter; the adapter only records.
Removing it changes no queue, timer, cancellation, or retry behavior, with one
exception: an observation holds its controller, so a controller that you drop
without closing it lives on while it is observed, and a concurrency sampler
that it has keeps being called.

In Rust v1 the crate records metrics only. The targeted library spans of
[D-092](../../decisions.md#d-092-user-traces-pass-through-cleanly-library-spans-are-targeted)
(admission wait, batch, backoff wait) are not shipped: to see the admission
wait in a trace, create the span yourself, as under [tracing](#tracing).

- **One set, several controllers.** Counters and histograms add up, and each
  gauge reports the sum over the controllers the set observes. Each gauge is
  read on its own, so the three values of one collection are not one instant.
  To tell controllers apart, give each its own set with its own
  `attributes`. Sets made by separate `ControllerMetrics::new` calls with equal
  attributes are not added up: clone one set instead.
- **Observe each controller once through a set.** A set cannot tell two handles
  of one controller apart: a controller observed twice through one set or its
  clones is in every gauge twice, for as long as both observations last.
- **An observation holds its controller.** `observe_rate` keeps a handle, and a
  handle keeps a controller alive, so dropping your own handles does not end a
  controller that is observed. Dropping the `Subscription` ends the
  observation. A detached observation ends at the first collection after the
  controller has closed; for a controller that you end by dropping it instead
  of closing it, keep the `Subscription` and drop it too.
- **A collection never drops a controller.** The SDK collects under a lock of
  its own, and a controller's last handle drops what your listeners and
  sampler captured. So the collection that finds a controller closed only
  takes it out of the gauges. Its handle is dropped by the next of these calls
  of yours, on your thread: `observe_rate` on that set or a clone of it, the
  drop of a `Subscription` of that set, or the drop of the set or a clone. A
  panic in a `Drop` of yours is caught there. Nothing runs in the background:
  if no such call comes, as for a set that was dropped before its controller
  closed (`instrument` above makes such a set), the handle stays until the SDK
  drops the gauges' callbacks, which is not before the meter provider is gone.
  To choose the moment, keep the `Subscription` and drop it after the close.
- **Several readers.** With more than one reader on the meter provider, the
  SDK hands a gauge's value to every reader whenever one collects, so a reader
  can export, once, the last values of a controller that has closed since.
- **Histograms** record seconds, with bucket boundaries from a millisecond to
  ten minutes; a view on your meter provider replaces them.

## Forward events to an async consumer

Listeners are synchronous. To process events in a task, bridge to a
**bounded** channel and count what you drop — never silently:

```rust
use limitful::{ControllerEvent, RateController, Subscription};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::mpsc;

pub fn forward(
    limit: &RateController,
) -> (
    mpsc::Receiver<ControllerEvent>,
    Arc<AtomicU64>,
    Subscription,
) {
    let (sender, receiver) = mpsc::channel(1_024);
    let dropped = Arc::new(AtomicU64::new(0));
    let counter = dropped.clone();
    let subscription = limit.subscribe(move |event| {
        if sender.try_send(event.clone()).is_err() {
            counter.fetch_add(1, Ordering::Relaxed); // consumer too slow or gone: visible, not silent
        }
    });
    (receiver, dropped, subscription)
}
```

`tokio::sync::broadcast` would also work for fan-out, but it drops the oldest
values for slow receivers (`RecvError::Lagged`) — acceptable for dashboards,
never for outcomes you must not miss.

## Cardinality

Static group names, `RejectReason`, `JobOutcome`, `CapacityReason`, and
wrapper names you allow-list are bounded: safe as labels. Job ids, dynamic
group keys (tenants, API keys, IPs), and error messages are unbounded: keep
them in events and logs, never in metric labels. `DynamicSnapshot` reports
counts, not keys, for this reason.
