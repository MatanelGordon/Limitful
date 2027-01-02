# Limitful for Python

Limitful keeps async work inside limits you choose: how many calls run at once,
how many may start per second, how many may wait, and for how long. It is a
bounded job queue and rate controller for `asyncio`, in the spirit of
Bottleneck, with retries, batching, per-tenant limits, and optional Redis
coordination across processes. It has no runtime dependencies, is fully typed,
and never drops queued work without telling you.

```text
pip install limitful                  # core: asyncio, Python 3.11+, no dependencies
pip install "limitful[redis]"         # RedisSynchronization over redis-py's asyncio client
pip install "limitful[otel]"          # OpenTelemetry metrics and spans (opentelemetry-api only)
pip install "limitful[prometheus]"    # a prometheus_client collector
```

> **Status: surface decided, implementation in progress** on this branch. The
> questions these pages once left open are settled
> ([owner decisions](./decisions.md#owner-decisions)): what cancellation and
> shutdown do to running work ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)), raise by default
> ([D-247](../../decisions.md#d-247-python-raises-by-default-and-offers-an-ok-or-err-form)), no `ParallelWorkers`
> ([D-260](../../decisions.md#d-260-python-v1-does-not-ship-parallelworkers)), a retrying function is
> accepted inside a controller ([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)), and the retry defaults
> ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay), [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)). Every
> queue owner defaults `max_queued` to 1024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) except a
> dynamic group's child, which states its own ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)).
> Behavior is defined by the language-neutral [docs](../../README.md); these
> pages define only the Python expression of it.

## Quick start

Limit an existing async function to eight calls in flight. With an
`async def fetch_user(...)` you already have, it is three lines:

<!-- dx: fragment -->
```python
from limitful import RateController

async with RateController(8, max_queued=100) as api:
    user = await api.run(fetch_user, http, "u-1")
```

The complete program:

```python
import asyncio

import httpx

from limitful import RateController


async def fetch_user(http: httpx.AsyncClient, user_id: str) -> dict[str, object]:
    response = await http.get(f"https://api.example.com/users/{user_id}")
    response.raise_for_status()
    user: dict[str, object] = response.json()
    return user


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as api:
        users = await asyncio.gather(*(api.run(fetch_user, http, f"u-{n}") for n in range(50)))
        print(len(users), "users; never more than 8 requests in flight")


asyncio.run(main())
```

- `RateController(8, max_queued=100)` allows 8 jobs to run and 100 to wait.
  `max_queued` is optional: leave it out and up to 1024 jobs wait, because
  every queue is bounded ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child),
  [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured)).
- `api.run(fn, *args)` submits one job and returns its result. The job's own
  exceptions reach you unchanged.
- Pass the function and its arguments, never a coroutine:
  `api.run(fetch_user, http, "u-1")`, not `api.run(fetch_user(http, "u-1"))`.
  A coroutine object cannot wait lazily in a queue or be retried, so `run`
  raises `TypeError` naming the fix.
- The 109th outstanding call raises `QueueFullError` instead of growing memory.
  For large inputs use [`api.map(...)`](./controller.md#fan-out-with-map), which
  feeds work in lazily.
- Prefer a function you can call as before? `fetch = api.wrap(fetch_user)` gives
  you an async function with the same signature and the same limit.

## Which controller do I need?

| You need | Use |
| --- | --- |
| At most 8 requests in flight | [`RateController`](./rate-controller.md) |
| At most 100 starts per second, or a token budget per minute | [`ThroughputController`](./throughput-controller.md) |
| Separate limits for a few known classes (plan tiers, endpoints) | [`GroupedRateController`](./grouped-rate-controller.md) |
| A limit per tenant, API key, or IP discovered at runtime | [`DynamicGroupController`](./dynamic-group-controller.md) |
| One bulk call for many concurrent single-item requests | [`AsyncAccumulator`](./async-accumulator.md) |
| Bulk calls bounded by tokens or bytes, not item count | [`WeightedAsyncAccumulator`](./weighted-async-accumulator.md) |
| Retries with backoff that never hold a slot while waiting | [`limitful.retry`](./retry-decorator.md) |
| A value refreshed in the background (health, quota, depth) | [`Probe`](./probe.md) |

A throughput limit is not a concurrency limit: 100 starts per second of calls
that take 10 seconds is about 1,000 calls in flight. Compose both when you need
both ([throughput-controller.md](./throughput-controller.md#composition)).

## Two users, one surface

### Simple: limit one function

```python
import asyncio

import httpx

from limitful import RateController


async def fetch_profile(http: httpx.AsyncClient, user_id: str) -> str:
    response = await http.get(f"https://api.example.com/profiles/{user_id}")
    response.raise_for_status()
    return str(response.json()["display_name"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as api:
        fetch = api.wrap(fetch_profile)
        print(await fetch(http, "u-42"))


asyncio.run(main())
```

### Advanced: the same controller, shared and observed

The simple code above keeps working unchanged; the advanced user only adds.
Constructor options set the queue, overflow, stage timeouts, and injected
clock and coordination. Several functions share one budget. Per-call options
(`priority=`, `deadline=`) go on `run`; a wrapped function takes only its own
arguments, so to attach options to one of its calls, call
`controller.run(original_function, ...)` instead. Outcomes become values with
`capture`, and shutdown is chosen explicitly.

```python
import asyncio
from dataclasses import dataclass

import httpx

from limitful import (
    Clock,
    Err,
    JobCancelledError,
    JobRejected,
    LimitfulEvent,
    Ok,
    RateController,
    RejectedError,
    SynchronizationScope,
    TaskFailedError,
    TimedOutError,
    Wait,
    capture,
)


@dataclass(frozen=True, slots=True)
class Charge:
    payment_id: str
    idempotency_key: str
    amount_cents: int


class Payments:
    def __init__(self, http: httpx.AsyncClient, controller: RateController) -> None:
        self._http = http
        self.charge = controller.wrap(
            self._charge, name="charge", deduplicate_by=lambda charge: charge.idempotency_key
        )

    async def _charge(self, charge: Charge) -> str:
        response = await self._http.post(
            "https://psp.example.com/charges",
            json={"payment": charge.payment_id, "amount": charge.amount_cents},
            headers={"Idempotency-Key": charge.idempotency_key},
        )
        response.raise_for_status()
        return str(response.json()["charge_id"])


async def send_receipt(http: httpx.AsyncClient, payment_id: str) -> None:
    (await http.post(f"https://mail.example.com/receipts/{payment_id}")).raise_for_status()


async def reconcile(http: httpx.AsyncClient, idempotency_key: str) -> None:
    response = await http.get(f"https://psp.example.com/charges?idempotency_key={idempotency_key}")
    response.raise_for_status()
    print("the PSP reports", response.json()["status"], "for", idempotency_key)


def report(event: LimitfulEvent) -> None:
    if isinstance(event, JobRejected):
        print("rejected", event.task_name, event.reason)


def build_controller(
    clock: Clock | None, synchronization: SynchronizationScope | None
) -> RateController:
    return RateController(
        32,
        max_queued=2_000,
        overflow=Wait(max_waiting=500),
        queue_wait_timeout=2.0,
        execution_timeout=15.0,
        graceful_shutdown_period=20.0,
        name="payments",
        clock=clock,
        synchronization=synchronization,
    )


async def checkout(
    controller: RateController, payments: Payments, http: httpx.AsyncClient, charge: Charge
) -> None:
    match await capture(payments.charge(charge)):
        case Ok(value=charge_id):
            print("charged", charge_id)
            await controller.run(send_receipt, http, charge.payment_id, priority=5, deadline=1.0)
        case Err(
            error=RejectedError()
            | JobCancelledError(stage="pre-admission" | "queued")
            | TimedOutError(stage="pre-admission" | "queue-wait")
        ):
            print("never sent to the PSP; the client may retry with the same key")
        case Err(error=TaskFailedError(cause=httpx.HTTPStatusError() as refused)) if (
            refused.response.status_code < 500
        ):
            print("the PSP declined the charge:", refused.response.status_code)
        case Err(
            error=TimedOutError(stage="execution")
            | JobCancelledError(stage="executing")
            | TaskFailedError()
        ):
            # The request may have reached the PSP: the outcome is unknown, not failed.
            await reconcile(http, charge.idempotency_key)
        case Err(error=error):
            print("not charged:", error)


async def main() -> None:
    controller = build_controller(clock=None, synchronization=None)
    async with httpx.AsyncClient() as http:
        with controller.subscribe(report):
            try:
                payments = Payments(http, controller)
                await checkout(controller, payments, http, Charge("pay-7", "checkout-91", 4_200))
            finally:
                # Inside the subscription, so the rejections that cancel-pending
                # produces are reported; inside the client's lifetime, so running
                # charges get their 20 s with a live client.
                await controller.aclose(mode="cancel-pending")


asyncio.run(main())
```

- `aclose` runs in `finally` **inside** `with controller.subscribe(...)`:
  closing produces events too (queued charges end as cancelled), and a
  listener removed before shutdown never sees them.
- It also runs inside the client's `async with`, so charges that are still
  running get the `graceful_shutdown_period` with an open HTTP client. What is
  still running after it is cancelled.
- A cancelled charge, whether by shutdown or because your own task was
  cancelled, may already have reached the PSP: reconcile it by its idempotency
  key.

Both users get the same scheduling behavior. Progressive disclosure comes from
optional arguments, not from different classes.

## Runtime model

- **Concurrency, not parallelism.** Limitful runs on one `asyncio` event loop.
  "Eight in flight" means eight awaiting calls overlap. CPU-bound work blocks
  the loop even inside a controller; run it with
  `await controller.run(lambda: asyncio.to_thread(work, x))` or an executor.
  A thread cannot be cancelled, so a job that must keep its slot until its
  thread ends waits for it, as in the
  [thread recipe](./rate-controller.md#keep-blocking-database-writes-off-the-event-loop-bounded).
- **One loop per controller.** A controller binds to the event loop that first
  uses it and raises a clear `RuntimeError` from another loop. Create it inside
  `main()`, a FastAPI lifespan, or a test, not at import time.
- **Not thread-safe.** Sync code and other threads reach controllers through
  `limitful.sync.LoopThread`, which runs them on one loop thread per process
  ([sync.md](./sync.md)).
- **What cancellation can do.** Cancelling the task that awaits `run` (directly,
  with `asyncio.timeout`, through a `TaskGroup`, or a server that cancels its
  handler) removes a **queued** job for good and cancels a **running** one. A
  client disconnect is not a cancellation unless something turns it into one
  ([integrations.md](./integrations.md#client-disconnects)). The controller
  cancels the job's task at once, you get `asyncio.CancelledError` at once, and
  the slot stays held until the task really ends
  ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
  [PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).
  Shutdown cancels running work after the controller's
  `graceful_shutdown_period`, and `execution_timeout` when it expires.
  Cancellation is cooperative: it lands at the job's next `await`.
- **`slot()` runs your block in your own task.** Your cancellation reaches it,
  as with `asyncio.Semaphore`, and shutdown cannot cancel it: it waits.
- **No signals, no hooks.** Limitful installs no signal handler and no
  `atexit` hook, and starts nothing at import. Shutting down on a signal is the
  application's choice ([Shutting down on a signal](./controller.md#shutting-down-on-a-signal)).

## Conventions

**Construction.** Classes with keyword arguments; the defining limit may be
positional. Invalid configuration raises `ValueError` or `TypeError` in
`__init__`, naming the argument. Durations are `float` seconds or `timedelta`.
A closed choice is spelled one of two ways, by one rule:

- If **any** member of the choice carries parameters, every member is a small
  frozen value, so they share one type: `overflow=Reject()` or
  `Wait(max_waiting=500)`; `strategy=SlidingWindow()` or
  `TokenBucket(capacity=200)`.
- If **no** member can carry parameters, the choice is a string literal the
  type checker enforces: `aclose(mode="drain" | "cancel-pending")` (Rust
  `Shutdown::Drain`/`CancelPending`, Go `limitful.Drain`/`CancelPending`),
  `over_max="reject" | "run-alone"` (Rust `OverMaxPolicy::Reject`/`RunAlone`,
  Go and C# `Strict`/`Flexible`), `mismatch="fail-batch" | "fail-missing"`.

See [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured).

**Errors and outcomes.** Limitful's own outcomes raise `LimitfulError`
subclasses (`QueueFullError`, `TimedOutError`, `JobCancelledError`, ...); your
job's exceptions propagate unchanged. `capture(awaitable)` turns any Limitful
call into `Ok | Err` for `match`. See
[controller.md](./controller.md#errors-and-outcomes) and
[PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented).

**Cancellation.** Task cancellation is the cancellation primitive; there is no
token argument. `deadline=` is the latest acceptable *start*; the three stage
timeouts (`pre_admission_timeout`, `queue_wait_timeout`, `execution_timeout`)
are distinct. See [controller.md](./controller.md#cancellation-and-deadlines).

**Lifecycle and shutdown.** Every stateful utility is an async context manager
whose exit drains (`aclose()`); `await x.aclose(mode="cancel-pending")` cancels
queued work instead. A repeated call awaits the shutdown already in progress.
A drain may escalate, never relax: `aclose(mode="cancel-pending")` during a
drain cancels what is still queued, and a drain after cancel-pending changes
nothing
([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
New submissions fail at once with `ControllerClosedError`, the
`controller-closed` category that INV-10 calls "fail with cancellation".
What each mode does to *running* work differs by resource: controllers cancel
it after their `graceful_shutdown_period` (with none, `cancel-pending` cancels
it at once and `drain` waits without limit; D-248), accumulators'
`cancel-pending` cancels running batches (D-187), and closing a `Probe` cancels
its in-flight read. The
[shutdown matrix](./controller.md#shutdown-by-resource) lists every resource.
See [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed).

**Time.** Every timer goes through an injectable `Clock`. `limitful.testing`
ships the three test helpers every page uses: `ManualClock` (time moves only
when you `await clock.advance(seconds)`), `settle()` (let every ready task run
before you assert or advance), and `EventRecorder`. See
[testing.md](./testing.md).

**Events.** `subscribe(listener)` delivers frozen dataclass events and returns a
`Subscription` (call it, or use it as a context manager, to unsubscribe).
`snapshot()` returns a frozen point-in-time value. Limitful never logs. See
[observability.md](./observability.md).

**Adapters and packaging.** One distribution. Redis, OpenTelemetry, and
Prometheus are extras; the sync bridge `limitful.sync.LoopThread` is in the
core; httpx, aiohttp, FastAPI, Starlette, logging, structlog, stamina, and
tenacity are complete recipes. See
[integrations.md](./integrations.md).

## Utility map

| Utility | Page | Python-native direction |
| --- | --- | --- |
| Shared controller contract | [controller.md](./controller.md) | `run(fn, *args)`, `wrap` as function or decorator, `slot()`, `map()` |
| RateController | [rate-controller.md](./rate-controller.md) | A bounded `asyncio.Semaphore` with a waiting room, stage timeouts, and events |
| ThroughputController | [throughput-controller.md](./throughput-controller.md) | Starts per period with an explicit strategy; one timer per controller |
| GroupedRateController | [grouped-rate-controller.md](./grouped-rate-controller.md) | A `groups` dict; `group_by` on each `wrap` |
| DynamicGroupController | [dynamic-group-controller.md](./dynamic-group-controller.md) | `configure_group(name) -> GroupConfig` with mandatory TTL and cap |
| ParallelWorkers | [parallel-workers.md](./parallel-workers.md) | Omitted: `TaskGroup` for pollers, executors for CPU |
| AsyncAccumulator | [async-accumulator.md](./async-accumulator.md) | DataLoader-shaped: `await acc.submit(item)` |
| WeightedAsyncAccumulator | [weighted-async-accumulator.md](./weighted-async-accumulator.md) | The same, closed by a weight budget |
| RetryDecorator | [retry-decorator.md](./retry-decorator.md) | `@limitful.retry(attempts=3, delay=0.2)` stacked above `wrap` |
| AdaptiveCapacityPolicy | [adaptive-capacity-policy.md](./adaptive-capacity-policy.md) | A pure `(state, sample) -> (state, proposal)` callable |
| Probe | [probe.md](./probe.md) | `async with Probe(read, every=5)`; `current()` or `None` |
| SynchronizationProvider | [synchronization-provider.md](./synchronization-provider.md) | A `typing.Protocol`; pass `synchronization=provider.scope("name")` |
| Redis synchronization | [redis-synchronization.md](./redis-synchronization.md) | `limitful.redis` over an app-owned `redis.asyncio.Redis` |
| Events and metrics | [observability.md](./observability.md) | Callbacks, frozen snapshots, OTel and Prometheus extras |
| Integrations | [integrations.md](./integrations.md) | httpx, aiohttp, FastAPI, Starlette, redis-py, logging, structlog, OTel, Prometheus, stamina, tenacity |
| Sync code (Python-only page) | [sync.md](./sync.md) | `limitful.sync.LoopThread`: one loop thread per process for Flask, Django, Celery, and scripts |
| Testing | [testing.md](./testing.md) | `ManualClock`, `EventRecorder`, pytest-asyncio |

## Naming

Concept names are the same in every Limitful binding; only casing and the
Python idiom differ. Every row that deviates from the shared naming contract
links the decision that records why.

| Concept | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Create a controller | `createRateController({ concurrency, maxQueued })` | `RateController.Create(...)`, `RateLimiter.Create(...)` | `RateController(8)`; `max_queued=` defaults to 1024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | [PY-003](./decisions.md#py-003-one-controller-resource-or-a-controller-plus-a-shared-limiter), [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Submit one job | — (call the wrapper) | `RunAsync(input, ct)` | `await controller.run(fn, *args, **job_options)` | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) |
| Bind a function | `controller.wrap(task, { name, deduplicateBy })` | `limiter.Wrap(fn, name)` | `controller.wrap(fn, name=..., deduplicate_by=...)` or `@controller.wrap` | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) (deviation: also a decorator) |
| Limit a block | — | — | `async with controller.slot(**job_options):` (Python only) | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) |
| Application input | One readonly object | One reference-type input | The function's own arguments | [PY-004](./decisions.md#py-004-how-do-application-arguments-reach-the-job) (deviation: no object-input rule) |
| Per-call envelope | `CallOptions` second argument | `JobOptions` overload | `JobOptions` `TypedDict`, passed as keyword arguments (`RateJobOptions` has no `cost`) | [PY-005](./decisions.md#py-005-how-are-per-job-options-attached) |
| Caller cancellation | `signal: AbortSignal` | `CancellationToken` | Cancel the awaiting task (no field); it reaches running work (D-248) | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) (deviation: no token) |
| Graceful shutdown period | `gracefulShutdownPeriod` | `GracefulShutdownPeriod` | `graceful_shutdown_period=` on each controller; no default | [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) |
| Latest start (deadline) | `startDeadline` | `Deadline` | `deadline=` (seconds or `timedelta`) | Contract name |
| Stage timeouts | `preAdmissionTimeout`, `queueWaitTimeout`, `executionTimeout` | same, PascalCase | `pre_admission_timeout=`, `queue_wait_timeout=`, `execution_timeout=` | Contract names |
| Expected outcomes | `Outcome` `{ ok, value \| error }` | `Result<T, LimitfulError>` | Raise by default; `capture()` → `Ok \| Err` | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) (D-247) |
| Queue full | `queue-full` | `QueueFullError` | `QueueFullError` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) (`Error` suffix) |
| Waiting room full | `waiting-room-full` | `WaitingRoomFullError` | `WaitingRoomFullError` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Deadline unreachable | `deadline-unreachable` | — | `DeadlineUnreachableError` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Timed out, with stage | `timed-out` + `stage` | `TimedOutError(Stage)` | `TimedOutError(stage="pre-admission" \| "queue-wait" \| "execution")`, a builtin `TimeoutError` | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Cancelled, with stage | `cancelled` + `stage` | `CancelledError(Stage)` | `JobCancelledError(stage="pre-admission" \| "queued" \| "executing")` for library cancellation; your own `asyncio.CancelledError` for yours | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) (deviation: never shadows `asyncio.CancelledError`) |
| Already queued | `already-queued` | `AlreadyQueuedError` | `AlreadyQueuedError(key=...)` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Invalid job options | `invalid-call-options` | `InvalidJobOptionsError` | `InvalidJobOptionsError` (also a `ValueError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Closed | `controller-closed` | `CancelledError(Shutdown)` | `ControllerClosedError` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Group resolution failed | `group-resolution-failed` | `GroupMatcherFailedError` | `GroupResolutionError(group=...)` with the resolver's exception as `__cause__` | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Task failure | `task-threw` with `cause` | `TaskFailedError(Cause)` | Your exception, unchanged; `TaskFailedError(cause=...)` inside `capture` | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
| Retry exhausted | `RetryExhaustedError` | aggregated error | `RetryExhaustedError`, an `ExceptionGroup` of **every** attempt | [PY-009](./decisions.md#py-009-how-are-exhausted-attempts-aggregated) |
| Overflow | `overflow: { type: "reject" } \| { type: "wait", maxWaiting }` | `Overflow` | `overflow=Reject()` (default) or `Wait(max_waiting=500)`; `UnboundedWait()` is explicit | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Shutdown modes | `close({ mode: "drain" \| "cancel-pending" })` | `StopAsync(Drain \| CancelPending)`, `DisposeAsync()` | `await aclose(mode="drain" \| "cancel-pending")`, `async with` | [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed) (deviation: `close` → `aclose`) |
| Advisory queries | `canStartNow`, `estimateStart` | `CanStartNow`, `EstimatedStartAt` | `can_start_now()`, `estimated_start_at() -> StartEstimate \| None` | Contract names |
| Snapshot | `snapshot()` | `Snapshot()` | `snapshot()` (frozen dataclass) | Contract name |
| Events | `subscribe(listener)` → unsubscribe | .NET events | `subscribe(listener)` → `Subscription` (callable, or `with`) | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Event classes | `{ type: "job-started", ... }`, `controller-state-changed` | records | `JobStarted`, ..., `StateChanged` (emitted by every resource) | [PY-016](./decisions.md#py-016-how-are-events-delivered) (deviation: class names) |
| Event source | `controllerId` | `ControllerId` | `source`: the utility's `name`, not necessarily unique | [PY-016](./decisions.md#py-016-how-are-events-delivered) (deviation) |
| Event fields | `from`/`to`, `queuedForMs`, `durationMs` | PascalCase | `previous`/`current`, `queued_for`, `duration` (float seconds; no `Ms`) | [PY-016](./decisions.md#py-016-how-are-events-delivered) (deviation: `from` is a keyword) |
| Rejection reasons | `queue-full`, ..., `controller-closed` | — | The same strings in `JobRejected.reason` | Contract names |
| Clock and test clock | `clock` | `TimeProvider`, `FakeTimeProvider` | `clock: Clock` (Protocol); `limitful.testing.ManualClock` | [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in) |
| Durations | branded milliseconds | `TimeSpan` | `float` seconds or `timedelta` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) (deviation: seconds) |
| Static group routing | `groupBy` on the controller | `Matches` predicates | `group_by=` on `wrap`, `group=` on `run` and `slot` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) (deviation: routing per wrapper) |
| Unmatched static group | `unmatched: { type: "use-group" }` | default group | `default_group="..."` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) |
| Global ceiling | `globalConcurrency` | `GlobalConcurrency` | `global_concurrency=` | Contract name |
| Dynamic group policy | `configureGroup` → `{ limit, per }` | `ConfigureGroup` | `configure_group=` → `GroupConfig.rate(limit)` or `GroupConfig.throughput(limit, per, strategy=...)`, each with a required `max_queued=` (D-246); the value keeps D-230's `limit` and nullable `per` | [PY-021](./decisions.md#py-021-how-is-a-dynamic-groups-policy-configured) (deviation: the policy is named at the call site, as in Rust and Go) |
| Awaited retry | `withRetry(fn, options)` | `RetryDecorator` | `limitful.retry()` (3 attempts, fixed 0.1 s delay; `attempts=`, and `delay=` or `backoff=`) → `RetryPolicy`, used as `@retry(...)` above `wrap` | [PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose) (deviation: decorator idiom), D-249, D-250 |
| Deferred retry | `createDeferredRetryQueue` | stateful retry resource | `DeferredRetryQueue(fn, policy=...)`; `max_queued=` defaults to 1024 (D-240) | [PY-011](./decisions.md#py-011-how-is-the-deferred-retry-path-exposed) |
| Accumulator submit | `createAsyncAccumulator(batch, ...)`, `submit(item)` | `AsyncAccumulator` | `AsyncAccumulator(batch, ...)`, `await acc.submit(item)` | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
| Keyed correlation | `correlation: { type: "keyed", ... }` | keyed mode | `key=` and a `Mapping` result | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
| Weighted over-max policy | `overMax: "reject" \| "run-alone"` | Strict, Flexible | `over_max="reject" \| "run-alone"` (required; a string literal, see Conventions) | Contract (TS) names |
| Positional mismatch policy | `mismatch: "fail-batch" \| "fail-missing"` | — | `mismatch="fail-batch"` (default) or `"fail-missing"` | Contract (TS) names |
| ParallelWorkers | omitted (D-216) | `ParallelWorkers` | omitted: `TaskGroup` workers and executors; a complete `ScaledWorkers` recipe (Go keeps the utility; Rust omits it, D-245) | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) (omission, D-260) |
| Probe | `createProbe(read, { every, freshFor, timeout })` | `Probe`, `ProbeFactory` | `Probe(read, every=..., fresh_for=..., refresh_timeout=...)` | [PY-019](./decisions.md#py-019-what-shape-does-probe-take) (deviation: `timeout` → `refresh_timeout`) |
| Shared probe scheduling | `ProbeScheduler` | `ProbeFactory` | `ProbeScheduler` | Contract name |
| Adaptive capacity | reducer, `createDefaultOverclockPolicy` | delegate, preset | `AdaptiveCapacityPolicy` Protocol, `adaptive_policy(...)`, `DefaultOverclockPolicy(...)` | Contract names |
| Call coalescing | `shareJobBy` | `ShareJobBy` | `controller.wrap(fn, share_job_by=key_fn)`; event `CallCoalesced`; exclusive with `deduplicate_by` | [D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls), [D-251](../../decisions.md#d-251-the-coalescing-key-option-is-named-sharejobby) |
| Fan-out over many inputs | `controller.map` (proposed in review) | `SelectControlled` | `async with controller.map(fn, items, max_pending=...) as results:` | [PY-022](./decisions.md#py-022-is-there-a-fan-out-helper) |
| SynchronizationProvider | `SynchronizationProvider`, `scope(name)` | `SynchronizationProvider` | `SynchronizationProvider` Protocol; `synchronization=provider.scope("name")` | Contract name |
| Claims | `SynchronizationClaim`, `GrantedClaim`, `{ type: "denied" }` | — | `SynchronizationClaim`, `GrantedClaim`, `DeniedClaim` | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) (a class per union case) |
| Claim denial time | `retryAt`, a coordination instant | — | `DeniedClaim(retry="at", retry_in=seconds)`, waited on the controller's `clock` | [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in) (deviation: relative seconds) |
| "Something changed" signal | provider-specific | — | `await scope.wait_changed()` | [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in) |
| Provider events | `degraded`, `recovered`, `peer-evicted` | — | `SynchronizationDegraded`, `SynchronizationRecovered`, `PeerEvicted` | [PY-016](./decisions.md#py-016-how-are-events-delivered) (deviation: a bare `Degraded` says too little) |
| Redis | `createRedisSynchronization`, ... | `RedisSynchronization`, ... | `limitful.redis.RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization` | Contract names |

## Siblings

The same twelve everyday operations in the three v1 proposals. Behavior is
identical (INV-13); only the spelling is native. The Rust and Go cells are
copied from those proposals' own READMEs as of this revision.

| Operation | Python | Rust | Go |
| --- | --- | --- | --- |
| Create | `RateController(8, max_queued=100)` | `RateController::builder(8).max_queued(100).build()?` | `limitful.NewRateController(8, limitful.WithMaxQueued(100))` |
| Run one job | `await c.run(fetch, url)` | `limit.run(async { .. }).await` | `c.Do(ctx, fn)`; `limitful.Call(ctx, c, fn)` for a value |
| Wrap a function | `fetch = c.wrap(fetch_user)` or `@c.wrap` | `limit.wrap(f).name("charge")`, then `.call(input)` | `limitful.Wrap(limitful.Named(c, "charge"), fn)` |
| Job options | `await c.run(fn, x, priority=2, deadline=0.5)` | `limit.run_with(JobOptions::new().priority(2).deadline(StartDeadline::within(d)), fut)` | `limitful.JobOptions{Priority: 2, Deadline: t}` with `DoWith`, `CallWith` |
| Match an error | `except QueueFullError:` or `match await capture(...)` | `Err(Error::QueueFull)`, `Err(Error::Task(e))` | `errors.Is(err, limitful.ErrQueueFull)`; `errors.AsType[*limitful.TaskError](err)` |
| Retry | `@limitful.retry()` or `@limitful.retry(attempts=3, delay=0.2)`, stacked above `c.wrap(fn)` | `Retry::attempts(3).delay(d).run(\|\| limit.run(..))` | `limitful.Retry(ctx, fn, limitful.WithAttempts(3), limitful.WithDelay(d))` |
| Close | `async with c:` or `await c.aclose(mode="cancel-pending")` | `limit.close(Shutdown::Drain)`, then `limit.closed().await` | `c.Close(limitful.Drain)` (blocks); `<-c.Done()` |
| Subscribe | `with c.subscribe(listener):` | `limit.subscribe(\|event\| ..)` → `Subscription` | `sub := c.Subscribe(64)`; `defer sub.Stop()`, or `limitful.WithObserver(fn)` |
| Snapshot | `c.snapshot()` | `limit.snapshot()` | `c.Snapshot()` |
| Test clock | `clock=ManualClock()`, then `await clock.advance(seconds)` | `#[tokio::test(start_paused = true)]`, or `.clock(ManualClock::new())` | `synctest.Test(t, ..)`, or `limitfultest.NewManualClock(t0)` with `clock.Advance(d)` |
| Accumulator submit | `await acc.submit(item)` | `acc.submit(item).await` | `a.Submit(ctx, item)` |
| Fan-out | Library API: `async with c.map(fn, items) as results:` | No library API: the standard combinator `stream::iter(items).map(\|x\| limit.run(work(x))).buffer_unordered(n)` | Library API: `for r := range limitful.Map(ctx, c, 16, inputs, fn)` over an `iter.Seq` ([channels.md](../../go/v1/channels.md#fan-out-over-many-inputs)), `iter.Seq2` for lazy reads |

Python and Go ship a library fan-out helper (`controller.map`, `limitful.Map`);
Rust uses the standard `buffer_unordered(n)` combinator. All three cap
outstanding submissions, whereas a plain `asyncio.gather` or `TaskGroup`
would submit everything at once
([PY-022](./decisions.md#py-022-is-there-a-fan-out-helper)). D-249 gives every
binding the same retry defaults: 3 attempts and a fixed 100 ms delay.

## More

- [decisions.md](./decisions.md) — the 27 Python decision records (PY-001…PY-027),
  starting with the [owner decisions](./decisions.md#owner-decisions).
- [research.md](./research.md) — verified research behind them.
- [dx-review.md](./dx-review.md) — independent developer-experience review rounds.
