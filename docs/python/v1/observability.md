# Observability

Limitful exposes raw data and never interprets it for you
([D-090](../../decisions.md#d-090-observability-is-event-driven-and-exposes-raw-data)):

- **Events**: `subscribe(listener)` calls your function with a frozen dataclass
  for every state change ([PY-016](./decisions.md#py-016-how-are-events-delivered)).
- **Snapshots**: `snapshot()` returns a frozen point-in-time value.
- **Metrics**: a `limitful[prometheus]` collector. An OpenTelemetry extra is
  decided and not built.

The core has no observability dependency and **never logs**. Logging,
structlog, OpenTelemetry, and Prometheus are listeners or snapshot readers you
add.

## Events

```python
import asyncio

from limitful import JobFinished, JobRejected, JobStarted, LimitfulEvent, RateController


def on_event(event: LimitfulEvent) -> None:
    match event:
        case JobStarted(task_name=task, queued_for=waited):
            print(f"{task} waited {waited:.3f}s")
        case JobFinished(task_name=task, outcome="failed", error=error):
            print(f"{task} failed: {error!r}")
        case JobRejected(reason=reason, source=controller):
            print(f"{controller} rejected a job: {reason}")
        case _:
            pass  # a partial listener ignores what it does not need


async def fetch(n: int) -> int:
    await asyncio.sleep(0)
    return n


async def main() -> None:
    async with RateController(2, max_queued=10, name="search") as search:
        subscription = search.subscribe(on_event)
        await asyncio.gather(*(search.run(fetch, n) for n in range(3)))
        subscription()  # unsubscribe; or use `with search.subscribe(on_event):`


asyncio.run(main())
```

Every event derives from `LimitfulEvent(source, occurred_at)`: `source` is the
utility's `name` (TypeScript's `controllerId`; a name you chose, not
necessarily unique), `occurred_at` its clock time. Durations are float seconds.
Each `JobRejected.reason` is the error category of the exception the caller
got: `controller-closed` is `ControllerClosedError`, `group-resolution-failed`
is `GroupResolutionError` (your `configure_group` raised).

| Event | Emitted by | Fields beyond `source`, `occurred_at` |
| --- | --- | --- |
| `JobQueued` | controllers, accumulators | `job_id`, `task_name`, `group`, `queue_depth` |
| `JobStarted` | controllers | `job_id`, `task_name`, `group`, `queued_for` |
| `JobFinished` | controllers, accumulators | `job_id`, `task_name`, `group`, `outcome` (`succeeded`, `failed`, `cancelled`, `timed-out`), `duration`, `error` |
| `JobRejected` | controllers, accumulators | `job_id`, `task_name`, `group`, `reason` (`queue-full`, `waiting-room-full`, `deadline-unreachable`, `already-queued`, `controller-closed`, `unmatched-group`, `group-capacity-reached`, `group-resolution-failed`, `overweight`) |
| `CallCoalesced` | controllers, for a wrapper with `share_job_by` | `job_id` (the shared job), `task_name`, `group` |
| `StateChanged` | every resource | `previous`, `current` (`running`, `draining`, `cancelling`, `closed`) |
| `EffectiveLimitChanged` | adaptive controllers | `nominal`, `previous`, `current`, `reason` |
| `AdaptivePolicyFailed` | adaptive controllers | `error` (your policy raised), `effective` (the limit kept) |
| `CreditsSpent` | throughput | `job_id`, `cost`, `remaining` |
| `GroupCreated`, `GroupEvicted`, `GroupCapacityReached` | dynamic groups | `group`, `active_groups`; `idle_for` on eviction |
| `BatchStarted`, `BatchFinished`, `ItemCarriedOver` | accumulators | `batch_id`, `size`, `weight`, `reason`, `outcome`, ...; `BatchFinished.error` (what the batch function raised, or its contract violation, else `None`) |
| `CompensationFailed` | accumulators | `batch_id`, `error`, `affected` (a tuple of the [affected items](./async-accumulator.md#compensate-a-batch-whose-callers-gave-up)) |
| `AttemptFailed`, `RetryFinished` | retry | `attempt`, `error`, `classified_as`, `next_delay`; `outcome` |
| `ProbeRefreshed`, `ProbeFailed` | probes | `generation`, `duration`; `error`, `consecutive_failures` |
| `SynchronizationDegraded`, `SynchronizationRecovered`, `PeerEvicted` | providers | `scope`, `reason`, `live_instances`; `degraded_for`; `instance_id`, `live_instances` (each controller's local share is in its own snapshot) |

A job that started and whose caller was then cancelled has its task cancelled.
When the task really ends it is reported as
`JobFinished(outcome="cancelled", error=<a failure it raised instead, or None>)`,
so it is never silently lost
([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
[PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).
A job that shutdown cancels is reported the same way.

### Delivery contract

- Listeners are called synchronously, after the state change is committed,
  never inside a scheduling critical section, in commit order per resource.
  There is no global order across resources.
- Listeners run **on the event loop**, synchronously. Raising cannot hurt the
  controller, but a slow listener delays every job on that loop. Keep listeners
  to in-memory work; for a slow sink, enqueue and let something else do the I/O
  (for logging, `QueueHandler` as below).
- A listener that raises never affects the job or the controller. The exception
  goes to `loop.call_exception_handler(...)`, asyncio's standard channel for
  unobserved errors (the default handler logs it on the `asyncio` logger; set
  your own handler to route it elsewhere).
- With no subscribers, no event objects are allocated.
- Whether delivery stays synchronous is a portable
  [open item](../../subsystems/observability.md#open-items).

## Snapshots

```python
import asyncio

from limitful import RateController


async def main() -> None:
    async with RateController(8, max_queued=100, name="checkout") as checkout:
        snapshot = checkout.snapshot()  # a frozen value: safe to keep, compare, or log
        print(
            snapshot.state,
            f"{snapshot.in_flight}/{snapshot.effective_concurrency}",
            f"queued {snapshot.queued}/{snapshot.max_queued}",
            f"waiting {snapshot.waiting_for_queue}",
            snapshot.totals,
        )


asyncio.run(main())
```

Controller and accumulator snapshots hold counts, states, and configuration
only: no queued items, arguments, or exceptions, so every field is safe to
export. Each utility page lists its fields. `ProbeSnapshot` is the exception:
`current` holds **your** probed value and `last_failure` the last exception
your read raised, so export only its counts and ages
([probe.md § Observability](./probe.md#observability)).

## Log with the standard library

A listener that formats and writes log records does I/O on the event loop. Put
a `QueueHandler` in front of the real handlers: the listener only enqueues, and
a `QueueListener` thread does the writing.

```python
import asyncio
import logging
import logging.handlers
import queue

from limitful import JobFinished, JobRejected, LimitfulEvent, RateController

log = logging.getLogger("app.limits")


def log_limits(event: LimitfulEvent) -> None:
    match event:
        case JobRejected(source=source, reason=reason, job_id=job_id):
            log.warning(
                "limit rejected job",
                extra={"controller": source, "reason": reason, "job_id": job_id},
            )
        case JobFinished(outcome="timed-out", source=source, job_id=job_id, duration=duration):
            log.error(
                "job timed out",
                extra={"controller": source, "job_id": job_id, "duration": duration},
            )
        case _:
            pass


async def deliver(message_id: str) -> None:
    await asyncio.sleep(0)  # hand the message to the SMTP relay


async def main() -> None:
    records: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
    writer = logging.handlers.QueueListener(records, logging.StreamHandler())
    log.addHandler(logging.handlers.QueueHandler(records))  # the listener never blocks on I/O
    log.setLevel(logging.INFO)
    writer.start()
    try:
        async with RateController(4, max_queued=10, name="mailer") as mailer:
            with mailer.subscribe(log_limits):
                await mailer.run(deliver, "msg-1")
    finally:
        writer.stop()  # flushes what is queued


asyncio.run(main())
```

## Log with structlog, correlated by job

`current_job()` returns the running job's `JobInfo` (id, controller, task name,
group) from a context variable. Jobs run with a copy of the submitter's
context, so `structlog.contextvars` bindings made before `run` are visible
inside the job too.

```python
import asyncio

import structlog

from limitful import JobRejected, LimitfulEvent, RateController, current_job

log = structlog.stdlib.get_logger("app.limits")


def log_rejections(event: LimitfulEvent) -> None:
    if isinstance(event, JobRejected):
        log.warning(
            "limit_rejected", controller=event.source, reason=event.reason, job_id=event.job_id
        )


async def send_invoice(invoice_id: str) -> None:
    job = current_job()
    log.info("sending_invoice", invoice_id=invoice_id, job_id=job.id if job else None)
    await asyncio.sleep(0)


async def main() -> None:
    structlog.contextvars.bind_contextvars(request_id="req-7")  # visible inside the job
    async with RateController(4, max_queued=100, name="invoices") as invoices:
        with invoices.subscribe(log_rejections):
            await invoices.run(send_invoice, "inv-1")


asyncio.run(main())
```

## OpenTelemetry

> **Not built in v1.** There is no `limitful.otel` module and no `limitful[otel]`
> extra. This section is the decided surface; its example does not run.

`limitful.otel.instrument(target, ...)` (install `limitful[otel]`, which
depends on `opentelemetry-api` only) records metrics from events and snapshots
and adds three targeted spans: admission wait, batch formation, and retry
backoff. Your own spans stay the parent and dominate the trace
([D-092](../../decisions.md#d-092-user-traces-pass-through-cleanly-library-spans-are-targeted)).

```python
import asyncio

from opentelemetry import metrics, trace

from limitful import RateController
from limitful.otel import instrument

tracer = trace.get_tracer("checkout")


async def reserve_stock(sku: str) -> None:
    with tracer.start_as_current_span("reserve_stock"):  # your span is the parent of the job's work
        await asyncio.sleep(0)


async def main() -> None:
    async with RateController(16, max_queued=500, name="inventory") as inventory:
        with instrument(
            inventory,
            meter=metrics.get_meter("limitful"),
            tracer=tracer,
            attributes={"service.component": "checkout"},
            allow_task_names=[
                "reserve-stock"
            ],  # anything else is recorded without a task attribute
        ):
            reserve = inventory.wrap(reserve_stock, name="reserve-stock")
            await reserve("SKU-1")


asyncio.run(main())
```

- Metrics: observable gauges over `snapshot()` (in flight, queued, waiting,
  effective limit) and counters and histograms from events (started, finished
  by outcome, rejected by reason, queue wait, duration). Metric and span names
  are a portable [open item](../../subsystems/observability.md#open-items).
- Attributes are bounded: task names and group names appear only when
  allowlisted; job ids never become attributes.
- Removing the extra changes telemetry only, never behavior.

## Prometheus

Install `limitful[prometheus]` (prometheus_client 0.20 or newer).
`prometheus_client` serves scrapes from its own thread, and Limitful objects are
not thread-safe ([runtime model](./README.md#runtime-model)). So the collector
never calls `snapshot()` from the scrape thread. `LimitfulCollector(targets,
*, every=5.0, clock=None)` is an async context manager that copies the numbers
of its targets' snapshots **on the event loop**, once on entry and then every
`every` seconds, and publishes them as one immutable tuple; a scrape only reads
that reference. Register it after entering it, and on the way out stop the HTTP
server and unregister the collector **before** its targets close.
The `SIGTERM` handler below is the application's own ([Shutting down on a signal](./controller.md#shutting-down-on-a-signal)).

```python
import asyncio
import signal

from prometheus_client import REGISTRY, start_http_server

from limitful import RateController, SlidingWindow, ThroughputController
from limitful.prometheus import LimitfulCollector


async def main() -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    payments = RateController(32, max_queued=1_000, name="payments")
    sms = ThroughputController(100, 1.0, strategy=SlidingWindow(), max_queued=1_000, name="sms")
    async with payments, sms, LimitfulCollector([payments, sms], every=5.0) as collector:
        REGISTRY.register(collector)
        server, thread = start_http_server(9100)
        try:
            await stop.wait()
        finally:
            await asyncio.to_thread(server.shutdown)  # stop scraping first
            thread.join(timeout=5.0)
            REGISTRY.unregister(collector)
        # leaving the block: the collector stops refreshing, then sms and payments drain


asyncio.run(main())
```

### What is exposed

Every sample has a `name` label, the utility's `name`. A target is anything with
a `name` and a `snapshot()`.

| Metric | Type | Snapshot field |
| --- | --- | --- |
| `limitful_in_flight` | gauge | `in_flight` |
| `limitful_queued` | gauge | `queued` |
| `limitful_waiting` | gauge | `waiting_for_queue` |
| `limitful_effective_limit` | gauge | `effective_concurrency` (jobs at once), else `effective_limit` (jobs per period) |
| `limitful_jobs_total{outcome=...}` | counter | `totals`: `succeeded`, `failed`, `rejected`, `cancelled`, `timed-out` |
| `limitful_snapshot_age_seconds` | gauge | how long ago the values were copied |

A metric is emitted only when the snapshot has its field; nothing is guessed. An
accumulator has no `in_flight` (it counts batches, not jobs), a
`DeferredRetryQueue` gives its totals, and a `Probe` and a synchronization
provider give only the age. A dynamic group controller gives the age and
`limitful_jobs_total`. A `GroupedRateController` gives `limitful_in_flight`,
the age, and `limitful_queued`, `limitful_waiting` and `limitful_jobs_total`
summed over its groups; it has no effective limit, and a call refused for a
group name it does not know is in no group's totals, so it is not counted.
`accepted` and `started` are not outcomes, so they are not in `jobs_total`.
Group names are never labels, and no value of yours (a probed value, an error)
is copied.

### Behavior

- Two targets with the same `name` are a `ValueError` at construction: their
  samples could not be told apart. For the same reason one registry accepts only
  one `LimitfulCollector`; give it all the targets.
- Nothing is copied or started before `async with`.
- Leaving the block (or `aclose()`) stops the refresh. A scrape after that still
  returns the last copy, and its age keeps growing; unregister the collector to
  stop exposing it.
- A `snapshot()` that raises is reported to
  `loop.call_exception_handler`. The other targets are still copied, and the
  failing one keeps its last values with a growing age.
- A closed target is still copied.
- Values are at most `every` seconds old while the loop is responsive. A blocked
  loop copies nothing, and the age shows it.
- An injected `clock` has its `now()` called from the scrape thread.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Event delivery | `subscribe` → unsubscribe function | .NET events | `subscribe` → `Subscription` (callable, context manager) | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Event shape | `{ type: "job-started", ... }` union | records | Frozen dataclasses, `match` by class | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Event names | `job-queued`, ..., `controller-state-changed` | records | `JobQueued`, ..., `StateChanged` (every resource emits it, not only controllers) | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Source field | `controllerId` | `ControllerId` | `source`: the utility's `name`, not necessarily unique | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Field names | `jobId`, `queuedForMs`, `durationMs`, `from`/`to` | PascalCase | `job_id`, `queued_for`, `duration` (float seconds, no `Ms` suffix), `previous`/`current` (`from` is a keyword) | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Rejection reasons | `queue-full`, ..., `controller-closed` | — | The same strings, plus Python's grouped and weighted reasons | Contract names |
| Provider events | `degraded`, `recovered`, `peer-evicted` | — | `SynchronizationDegraded`, `SynchronizationRecovered`, `PeerEvicted` | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Listener errors | Optional `onListenerError` | — | `loop.call_exception_handler` | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| OTel | `@limitful/opentelemetry` package | separate package | `limitful[otel]` extra | [PY-023](./decisions.md#py-023-how-are-integrations-packaged) |
| Prometheus | — | — | `limitful[prometheus]` collector that caches snapshots on the loop | [PY-023](./decisions.md#py-023-how-are-integrations-packaged) |
