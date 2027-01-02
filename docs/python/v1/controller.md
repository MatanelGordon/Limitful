# The shared controller surface

`RateController` and `ThroughputController` are peers that share one surface:
submission, `JobOptions`, advisory admission queries, lifecycle, snapshots, and
events ([shared controller contract](../../subsystems/controller-contract.md)).
This page shows that surface once; each controller's page adds only what is
specific to it.

The grouped controllers share the lifecycle, events, and job options, but every
submission names a group, and they have **no `map`**:

| Peer controllers | `GroupedRateController` / `DynamicGroupController` |
| --- | --- |
| `await run(fn, *args, **options)` | `await run(fn, *args, group="pro", **options)` |
| `wrap(fn, name=..., deduplicate_by=..., share_job_by=...)` | `wrap(fn, group_by=lambda *args: ..., name=..., deduplicate_by=..., share_job_by=...)` |
| `async with slot(**options):` | `async with slot(group="pro", **options):` |
| `can_start_now(**options)` | `can_start_now("pro", **options)` |
| `estimated_start_at(**options)` | `estimated_start_at("pro", **options)` |
| `async with map(fn, items, ...)` | none: route with `wrap(..., group_by=...)` and feed it from a `TaskGroup` |

`GroupedRateController` takes `RateJobOptions` (no `cost`); `DynamicGroupController`
takes `JobOptions` because a group may be a throughput group.

## Four ways to submit work

| Shape | Use it when | Per-call `JobOptions` |
| --- | --- | --- |
| `await controller.run(fn, *args, **options)` | You call something once, or need options per call | Yes |
| `fn = controller.wrap(fn)` or `@controller.wrap` | Callers should keep calling an ordinary function | No (use `run`) |
| `async with controller.slot(**options):` | You limit a block of code rather than one function | Yes |
| `async with controller.map(fn, items, max_pending=...) as results:` | You process a large iterable with bounded outstanding submissions | No |

All four share the controller's one budget, queue, events, and lifecycle
([PY-002](./decisions.md#py-002-what-is-the-primary-entry-point)). Of the ways
to submit a **function**, only `run` takes per-call options; `slot` takes them
for a block.

### `run`: submit one job

```python
import asyncio
from functools import partial

import httpx

from limitful import RateController


async def fetch_order(
    http: httpx.AsyncClient, order_id: str, *, expand: bool = False
) -> dict[str, object]:
    params = {"expand": "lines"} if expand else {}
    response = await http.get(f"https://orders.example.com/{order_id}", params=params)
    response.raise_for_status()
    order: dict[str, object] = response.json()
    return order


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(16, max_queued=500) as orders:
        plain = await orders.run(fetch_order, http, "ord-1")
        urgent = await orders.run(fetch_order, http, "ord-2", priority=9, deadline=0.25)
        expanded = await orders.run(partial(fetch_order, http, "ord-3", expand=True))
        print(plain["id"], urgent["id"], expanded["id"])


asyncio.run(main())
```

- `fn` is the function, not a coroutine: `run(fetch_order, http, "ord-1")`, never
  `run(fetch_order(http, "ord-1"))`. A coroutine object cannot be queued lazily
  or retried, and Limitful raises `TypeError` naming the fix.
- Positional arguments follow `fn` and are type-checked against it
  (`TypeVarTuple`). Keyword arguments of `run` are Limitful's own
  [`JobOptions`](#joboptions); pass the job's keyword arguments with
  `functools.partial` or a lambda, as with `loop.run_in_executor(None, fn, *args)`.
- A keyword that is not a `JobOptions` key, such as
  `run(fetch_order, http, "ord-3", expand=True)`, raises
  `TypeError("run() got an unexpected keyword 'expand'; bind the job's keyword
  arguments with functools.partial")` before anything is queued. A known key
  with an invalid value (`cost=0`, or `cost` on a rate controller) raises
  `InvalidJobOptionsError`. The type checker rejects both earlier.
- `run` returns the job's value, or raises the job's own exception unchanged.

### `wrap`: bind once, call many times

```python
import asyncio

import httpx

from limitful import RateController


class Catalog:
    def __init__(self, http: httpx.AsyncClient, controller: RateController) -> None:
        self._http = http
        self.product = controller.wrap(self._product)  # same signature, shared limit
        self.stock = controller.wrap(self._stock, name="stock")

    async def _product(self, sku: str) -> str:
        response = await self._http.get(f"https://catalog.example.com/products/{sku}")
        response.raise_for_status()
        return str(response.json()["title"])

    async def _stock(self, sku: str, warehouse: str = "eu-1") -> int:
        response = await self._http.get(f"https://stock.example.com/{warehouse}/{sku}")
        response.raise_for_status()
        return int(response.json()["available"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(10, max_queued=200) as controller:
        catalog = Catalog(http, controller)
        title, available = await asyncio.gather(
            catalog.product("SKU-1"), catalog.stock("SKU-1", warehouse="us-2")
        )
        print(title, available)


asyncio.run(main())
```

`wrap` returns a plain `async def` function with the same parameters
(`ParamSpec`), `__name__`, `__doc__`, and `__wrapped__`. It does not run
anything until called. Bind it where the controller is created: in `__init__`,
a FastAPI lifespan, or a test. `name=` labels every event the wrapper causes.

The same method works as a decorator when the controller already exists:

```python
import asyncio

from limitful import RateController


async def main() -> None:
    async with RateController(4, max_queued=100) as exports:

        @exports.wrap(name="export-csv")
        async def export_csv(report_id: str) -> int:
            await asyncio.sleep(0)
            return len(report_id)

        print(await export_csv("q3-revenue"))


asyncio.run(main())
```

The decorator form takes `name=` only. `deduplicate_by` and `share_job_by` are
typed from the function's own parameters, which a decorator factory has not
seen yet, so to add [deduplication](#deduplication) or
[call coalescing](#call-coalescing) call the method form,
`controller.wrap(fn, deduplicate_by=...)`.

**Module-level controllers.** A controller binds to the event loop that first
uses it. In a production server there is one loop per process, so a
module-level controller with `@controller.wrap` functions works there. It
breaks where several loops run in one process: pytest-asyncio's default
function-scoped loops, or a script that calls `asyncio.run` twice; the second
loop gets a `RuntimeError`. It also cannot take a test's `ManualClock`. If you
keep the module-level form, run the tests that touch it on one loop
(`asyncio_default_test_loop_scope = "session"` and
`asyncio_default_fixture_loop_scope = "session"` in pytest-asyncio's
configuration) and accept wall-clock time there; binding at a composition root
(a lifespan, `__init__`, `main`) avoids both limits
([PY-002](./decisions.md#py-002-what-is-the-primary-entry-point)).

### `slot`: limit a block

```python
import asyncio

import httpx

from limitful import RateController


async def sync_inventory(controller: RateController, http: httpx.AsyncClient, store: str) -> int:
    async with controller.slot(priority=1) as job:
        listing = await http.get(f"https://pos.example.com/{store}/inventory")
        listing.raise_for_status()
        items: list[dict[str, object]] = listing.json()
        await http.post("https://erp.example.com/inventory", json=items, headers={"X-Job": job.id})
        return len(items)


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(3, max_queued=20) as controller:
        counts = await asyncio.gather(
            *(sync_inventory(controller, http, s) for s in ("berlin", "lyon"))
        )
        print(counts)


asyncio.run(main())
```

`slot()` applies the same admission (queue, overflow, `deadline`,
`queue_wait_timeout`) to the block. The block runs in **your** task, so
cancelling your task interrupts it, as with `async with asyncio.Semaphore(...)`.
The controller never interrupts it, so `execution_timeout` cannot stop it: a
block that outlasts it keeps its slot until it ends, is reported as
`JobFinished(outcome="timed-out")`, and then raises
`TimedOutError(stage="execution")` (an exception the block raised itself is kept
instead). The block is the job: what it raises reaches you unchanged, and inside
[`capture`](#values-on-request-capture) it is that job's failure,
`Err(TaskFailedError(cause=...))`. To stop the block, put `async with asyncio.timeout(...)` inside it. A
job submitted with `run` or `wrap` runs
in a task the controller owns: cancelling you cancels it too, but you are
released at once while it unwinds
([cancellation](#cancellation-and-deadlines)). Shutdown differs as well: a
controller can cancel a job it owns and cannot cancel your block, so it waits
for the block ([PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop),
[D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).

## Fan-out with `map`

`asyncio.gather` over 10,000 submissions is correct and still surprising: with
the default `Reject` overflow, every submission beyond what the queue can hold
raises `QueueFullError`. `map` feeds the iterable lazily, keeps at most
`max_pending` of **its own** submissions outstanding, and yields results in
input order. `map` is on the two peer controllers only.

```python
import asyncio
from pathlib import Path

import httpx

from limitful import RateController


async def main() -> None:
    paths = sorted(Path("uploads").glob("*.jpg"))
    async with httpx.AsyncClient() as http, RateController(8, max_queued=32) as uploads:

        async def upload(path: Path) -> str:
            body = await asyncio.to_thread(path.read_bytes)  # file I/O off the event loop
            response = await http.put(f"https://files.example.com/{path.name}", content=body)
            response.raise_for_status()
            return path.name

        # Stops at the first failure and cancels the uploads still running.
        async with uploads.map(upload, paths, max_pending=8) as names:
            async for name in names:
                print("uploaded", name)


asyncio.run(main())
```

To keep going past failures, ask for one outcome per item instead. This is an
alternative to the program above, not a second pass:

```python
import asyncio
from pathlib import Path

import httpx

from limitful import Err, Ok, ThroughputController, TokenBucket


async def main() -> None:
    paths = sorted(Path("uploads").glob("*.jpg"))
    storage_api = ThroughputController(
        20, 1.0, strategy=TokenBucket(capacity=20), max_queued=64, name="storage-api"
    )
    async with httpx.AsyncClient() as http, storage_api:

        async def upload(path: Path) -> str:
            body = await asyncio.to_thread(path.read_bytes)
            response = await http.put(f"https://files.example.com/{path.name}", content=body)
            response.raise_for_status()
            return path.name

        async with storage_api.map(upload, paths, max_pending=32, capture=True) as outcomes:
            async for outcome in outcomes:
                match outcome:
                    case Ok(value=name):
                        print("uploaded", name)
                    case Err(error=error):
                        print("failed:", error)


asyncio.run(main())
```

| `map` argument | Default | Meaning |
| --- | --- | --- |
| `max_pending` | `RateController`: its `concurrency`. `ThroughputController`: **required** (it has no concurrency to derive one from) | How many of this call's submissions may be queued or running at once. Must be at least 1 and at most `max_queued` (throughput) or `concurrency + max_queued` (rate), so `map` cannot overflow the queue by itself; a larger value raises `ValueError` |
| `capture` | `False` | `True` yields `Ok \| Err` per item and keeps going |

What `map` does and does not promise:

- It bounds **its own** load. It does not reserve queue room
  ([D-113](../../decisions.md#d-113-admission-estimation-is-advisory-and-never-reserves-capacity)):
  other producers sharing the controller, or an adaptive or coordinated limit
  below nominal, can still fill the queue. A submission rejected that way is a
  normal item outcome: without `capture`, its `QueueFullError` is raised from
  the iterator at that item's position; with `capture=True`, it is
  `Err(QueueFullError(...))` and `map` continues. `map` never retries it.
- A closed controller ends the feed, also with `capture=True`: the first item
  refused with `ControllerClosedError` is the last one pulled from `items`. You
  get the outcomes of what was submitted before it, then one
  `Err(ControllerClosedError(...))`, and the iteration stops. This holds for an
  endless `items` too.
- A `StopAsyncIteration` raised by the mapped function (without `capture`) or by
  `items` is raised as a `RuntimeError` that chains it, so it cannot end your
  `async for` early with items silently dropped.
- With `overflow=Wait(...)`, a full queue makes `map` wait for room instead:
  admission backpressure, bounded by the waiting room and
  `pre_admission_timeout`.
- Leaving the block early (a `break`, an exception, cancellation) stops feeding,
  removes this call's queued submissions, and cancels its running ones (D-248).
  It does not wait for them to unwind; each keeps its slot until its task ends.
- The mapped function must not submit to the **same** controller (for example
  a function that retries with `controller.run` inside): that nests a job
  inside a job, and with every slot held by outer jobs the inner calls can
  never start ([Composition rules](#composition-rules)). Mapping a
  `limitful.retry` function is accepted but is the usually-wrong order: each
  item holds its slot through every backoff. To retry, map the plain function
  with `capture=True` and submit the failed items again in a second `map`
  after a delay.
- `items` is a synchronous iterable, possibly endless; an async iterable is a
  `TypeError`.
- `map` takes a one-argument function; bind the rest with `functools.partial`.
  Use `asyncio.to_thread` for blocking file reads: cancelling it stops the
  *wait*, not a read already running in its thread.

## JobOptions

`JobOptions` is a `TypedDict` of keyword-only arguments accepted by `run`,
`slot`, and the advisory queries. Every key is optional; function-only
submission stays the simple path ([PY-005](./decisions.md#py-005-how-are-per-job-options-attached)).

| Key | Type | Default | Meaning |
| --- | --- | --- | --- |
| `id` | `str` | generated | Correlation id in events and errors. Not a deduplication key |
| `priority` | `int` | neutral (FIFO) | Selection order among queued jobs; higher runs first. Band count and the aging rule are `Undecided` ([D-112](../../decisions.md#d-112-priority-is-optional-banded-and-protected-by-aging)) |
| `deadline` | `float \| timedelta` | none | Latest acceptable start, relative to submission ([D-115](../../decisions.md#d-115-deadline-aware-admission-rejects-at-submission-with-controller-bounded-accuracy)) |
| `cost` | `int` | `1` | `ThroughputController` only: credits spent at launch. `RateController` accepts no `cost` ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)): its options type is `RateJobOptions`, and an untyped caller gets `InvalidJobOptionsError` |

Options are read once at submission and frozen with the queued job (D-111).
They never raise a hard limit and never make cancellation non-terminal.

```python
import asyncio

from limitful import RateController, RateJobOptions


async def notify(user_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    interactive: RateJobOptions = {"priority": 8, "deadline": 0.2}
    async with RateController(4, max_queued=100) as notifications:
        await notifications.run(notify, "u-1", **interactive)
        await notifications.run(notify, "u-2", id="welcome-u-2")


asyncio.run(main())
```

## Deduplication

Queued-job deduplication is configured per wrapper. `deduplicate_by` receives
the same arguments as the function (fully typed) and returns a hashable key. A
second submission while the same key is **queued** raises `AlreadyQueuedError`;
it never attaches to the first call's result
([D-184](../../decisions.md#d-184-optional-queued-job-deduplication-rejects-duplicates)).
A job that has already started is no longer queued, so it does not block a
second submission.

This program makes the first invoice actually wait in the queue: it holds the
only slot with `slot()`, waits for the `JobQueued` event, and only then submits
the duplicate. Leaving the `slot()` block releases the slot even if something
fails, so the first invoice always runs.

```python
import asyncio
from dataclasses import dataclass

from limitful import AlreadyQueuedError, JobQueued, LimitfulEvent, RateController


@dataclass(frozen=True, slots=True)
class Invoice:
    customer_id: str
    request_id: str


async def issue_invoice(invoice: Invoice) -> str:
    await asyncio.sleep(0)  # POST to the billing provider
    return f"inv-{invoice.request_id}"


async def main() -> None:
    async with RateController(1, max_queued=10) as billing:
        issue = billing.wrap(
            issue_invoice, deduplicate_by=lambda invoice: (invoice.customer_id, invoice.request_id)
        )
        queued = asyncio.Event()

        def on_event(event: LimitfulEvent) -> None:
            if isinstance(event, JobQueued) and event.task_name == "issue_invoice":
                queued.set()

        with billing.subscribe(on_event):
            async with asyncio.TaskGroup() as tasks:
                async with billing.slot():  # hold the only slot so the first invoice must queue
                    first = tasks.create_task(issue(Invoice("c-1", "r-9")))
                    await queued.wait()
                    try:
                        await issue(Invoice("c-1", "r-9"))
                    except AlreadyQueuedError as exc:
                        print("duplicate of a queued job:", exc.key)
        print(first.result())


asyncio.run(main())
```

Keys are namespaced per wrapper, so two wrapped functions never collide.
Deduplication is not idempotency: still send your idempotency key downstream.
In-flight deduplication is not specified; to attach to a running job instead,
use call coalescing. A wrapper has at most one of the two.

## Call coalescing

A burst of identical reads (one tenant's settings, one product page, one token
refresh) should cost one call. `wrap(fn, share_job_by=key_fn)` turns
coalescing on for that wrapper
([D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls),
[D-251](../../decisions.md#d-251-the-coalescing-key-option-is-named-sharejobby)).
`share_job_by` receives the same arguments as the function and returns a
hashable key. While a job with that key is **queued or running**, a new call
with the key does not submit another job: it attaches to that one.

| Rule | Behavior |
| --- | --- |
| Cost of a burst | One queue entry, one slot, one execution, one set of job events |
| Announcement | Each attachment emits `CallCoalesced` once, with the shared job's `job_id` |
| Outcome | Every attached caller gets the same one: the value, the job's exception, or the library outcome (a queue-wait timeout, a shutdown) |
| Caching | None. Once the outcome is delivered, the next call with the key starts a new job |
| One caller is cancelled | Only that caller leaves, with its own `asyncio.CancelledError`, at once |
| Every caller is cancelled | The shared job is cancelled as any caller would cancel it (D-248): removed if queued, its task cancelled if running. The next call with the key starts a new job, even while the old one is still unwinding |
| With `deduplicate_by` | `ValueError`: a wrapper has one duplicate policy |
| Keys | Per wrapper, not per group: on a grouped controller, put the group in the key when results differ by group |
| Job options | A wrapped call takes none, so the per-caller `deadline` and `id` of [D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation) have no spelling in Python v1 |

Every attached caller receives the same object, not a copy: return an immutable
value, or treat it as read-only. When every caller has left, the old job may
still be unwinding while a new call with the key starts a new job, so two
executions can briefly overlap.

```python
import asyncio

from limitful import CallCoalesced, LimitfulEvent, RateController


async def load_settings(tenant_id: str) -> dict[str, str]:
    await asyncio.sleep(0)  # one read from the settings service
    return {"tenant": tenant_id, "theme": "dark"}


async def main() -> None:
    attached = 0

    def count(event: LimitfulEvent) -> None:
        nonlocal attached
        if isinstance(event, CallCoalesced):
            attached += 1

    async with RateController(4, max_queued=100) as api:
        settings = api.wrap(load_settings, share_job_by=lambda tenant_id: tenant_id)
        with api.subscribe(count):
            results = await asyncio.gather(*(settings("acme") for _ in range(20)))
        print(len(results), "callers;", attached, "attached to the first call's job")


asyncio.run(main())
```

Coalescing suits idempotent reads. It is not a cache, and it never retries.

## Errors and outcomes

### Exceptions by default

Limitful's own outcomes raise subclasses of `LimitfulError`. Your job's
exceptions propagate **unchanged**, so `except httpx.HTTPStatusError` keeps
working through a controller ([PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented)).

| Exception | Raised when | Also a |
| --- | --- | --- |
| `QueueFullError` | The queue is full under `Reject` overflow | `RejectedError` |
| `WaitingRoomFullError` | The queue and the `Wait` waiting room are both full | `RejectedError` |
| `DeadlineUnreachableError` | The controller can prove the `deadline` cannot be met | `RejectedError` |
| `AlreadyQueuedError` | A wrapper's `deduplicate_by` key is already queued | `RejectedError` |
| `ControllerClosedError` | Submitted after shutdown began (INV-10) | `RejectedError` |
| `UnmatchedGroupError` | `GroupedRateController` only: no group matched and there is no `default_group` | `RejectedError` |
| `GroupCapacityReachedError` | `DynamicGroupController` only: `max_active_groups` reached and nothing is evictable | `RejectedError` |
| `GroupResolutionError` | `DynamicGroupController` only: your `configure_group` raised (its exception is `__cause__`) | — |
| `TimedOutError` (`stage`: `"pre-admission"`, `"queue-wait"`, `"execution"`) | A configured stage timeout expired | `TimeoutError` |
| `JobCancelledError` (`stage`: `"pre-admission"`, `"queued"`, `"executing"`) | Limitful cancelled the job, for example cancel-pending shutdown | — |
| `InvalidJobOptionsError` | A known `JobOptions` key with an invalid value, such as `cost=0` or `cost` on a rate controller | `ValueError` |
| `TypeError` (not a `LimitfulError`) | A programming error at the call: an unknown keyword (`expand=True`), a coroutine object instead of a function, or a function that returned no awaitable | — |
| `RetryExhaustedError` | Every attempt of a retry policy failed | `ExceptionGroup` |
| `TaskFailedError` | Only inside `capture()`: your job raised; the original is `cause` and `__cause__` | — |

Your own cancellation is always your own `asyncio.CancelledError`; Limitful never
raises `CancelledError` for its outcomes and never swallows yours.

Every `LimitfulError` carries `source` (the `name` of the controller or utility
that produced it) and `job_id` (the submission it belongs to, or `None` when
the call was refused before it became a job). Use them when a job itself calls
another controller: see [Whose error is it?](#whose-error-is-it).

```python
import asyncio

import httpx

from limitful import JobCancelledError, RateController, RejectedError, TimedOutError


async def load_report(http: httpx.AsyncClient, report_id: str) -> bytes:
    response = await http.get(f"https://reports.example.com/{report_id}")
    response.raise_for_status()
    return response.content


async def main() -> None:
    controller = RateController(4, max_queued=50, queue_wait_timeout=1.0, execution_timeout=10.0)
    async with httpx.AsyncClient() as http, controller:
        try:
            report = await controller.run(load_report, http, "weekly")
            print(len(report))
        except RejectedError as exc:  # map to HTTP 429/503
            print("rejected:", type(exc).__name__)
        except TimedOutError as exc:
            print("timed out while", exc.stage)
        except JobCancelledError as exc:
            print("cancelled by shutdown while", exc.stage)
        except httpx.HTTPStatusError as exc:  # the job's own failure, unchanged
            print("report service returned", exc.response.status_code)


asyncio.run(main())
```

### Values on request: `capture`

`capture(awaitable)` awaits one Limitful call and returns `Ok(value)` or
`Err(error)`, where `error` is always a `LimitfulError`. A job failure becomes
`TaskFailedError(cause=...)` so the categories match the shared
[error contract](../../subsystems/controller-contract.md#error-contract).
`unwrap()` raises exactly what a plain `await` would have raised: the original
exception, never the `TaskFailedError` wrapper.

```python
import asyncio

import httpx

from limitful import (
    Err,
    Ok,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    capture,
)


async def price(http: httpx.AsyncClient, sku: str) -> float:
    response = await http.get(f"https://pricing.example.com/{sku}")
    response.raise_for_status()
    return float(response.json()["price"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as pricing:
        match await capture(pricing.run(price, http, "SKU-1")):
            case Ok(value=amount):
                print("price", amount)
            case Err(error=QueueFullError()):
                print("pricing is saturated")
            case Err(error=TimedOutError(stage=stage)):
                print("timed out while", stage)
            case Err(error=TaskFailedError(cause=httpx.HTTPStatusError() as cause)):
                print("pricing said", cause.response.status_code)
            case Err(error=error):
                print("not priced:", error)

        outcome = await capture(pricing.run(price, http, "SKU-2"))
        print(outcome.unwrap())  # raises exactly what a plain await would raise


asyncio.run(main())
```

`capture` never catches `asyncio.CancelledError`; cancellation is not an outcome
you can ignore.

### Whose error is it?

A job may call another controller, and that inner call can fail with the same
exception types: an inner `QueueFullError` means a *dependency* is saturated,
not this controller. The rules:

- **Plain `await` (the default):** a `LimitfulError` raised inside the job
  propagates unchanged, like any job exception. Its `source` names the
  controller that produced it, so compare `exc.source` with the controller you
  called.
- **`capture`:** it attributes every failure to the submission it awaited.
  Outcomes of that submission (its admission, queueing, stage timeouts,
  cancellation) are `Err(error)` as they are. Everything the job raised,
  including another controller's `LimitfulError`, is
  `Err(TaskFailedError(cause=...))`. Limitful marks exceptions that leave a job,
  so this does not depend on names.
- **`unwrap()`** on that `Err` raises the inner `QueueFullError` itself, exactly
  as the plain `await` would.

```python
import asyncio

import httpx

from limitful import Err, Ok, QueueFullError, RateController, TaskFailedError, capture


async def fx_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"https://fx.example.com/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


async def price_in(http: httpx.AsyncClient, fx: RateController, sku: str, currency: str) -> float:
    response = await http.get(f"https://pricing.example.com/{sku}")
    response.raise_for_status()
    rate = await fx.run(fx_rate, http, currency)  # a second controller, inside the job
    return float(response.json()["price"]) * rate


async def main() -> None:
    pricing = RateController(8, max_queued=100, name="pricing")
    fx = RateController(2, max_queued=4, name="fx")
    async with httpx.AsyncClient() as http, pricing, fx:
        match await capture(pricing.run(price_in, http, fx, "SKU-1", "EUR")):
            case Ok(value=amount):
                print("EUR", amount)
            case Err(error=QueueFullError()):
                print("our pricing queue is full: answer 429")
            case Err(error=TaskFailedError(cause=QueueFullError() as dependency)):
                print(dependency.source, "is saturated: answer 503")
            case Err(error=error):
                print("not priced:", error)

        try:
            await pricing.run(price_in, http, fx, "SKU-2", "USD")
        except QueueFullError as exc:
            status = 429 if exc.source == pricing.name else 503
            print("rejected by", exc.source, "->", status)


asyncio.run(main())
```

## Cancellation and deadlines

Python has three different time limits around a call. They compose; they never
replace each other ([PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio)).

| Limit | Written as | Covers | When it fires |
| --- | --- | --- | --- |
| Your end-to-end budget | `async with asyncio.timeout(3):` | Waiting **and** running | You get `TimeoutError`; a queued job is removed; a running job is cancelled (D-248) |
| Latest start | `run(..., deadline=0.5)` | Admission and queueing | Rejected at submission if provably late (`DeadlineUnreachableError`), else removed when it expires (`TimedOutError(stage="queue-wait")`) |
| Stage timeouts | `pre_admission_timeout=`, `queue_wait_timeout=`, `execution_timeout=` | One stage each | `TimedOutError(stage=...)`; `execution` also cancels the running job |

```python
import asyncio

import httpx

from limitful import RateController, TimedOutError


async def geocode(http: httpx.AsyncClient, address: str) -> tuple[float, float]:
    response = await http.get("https://geo.example.com/search", params={"q": address})
    response.raise_for_status()
    hit = response.json()[0]
    return float(hit["lat"]), float(hit["lon"])


async def main() -> None:
    geo = RateController(5, max_queued=100, execution_timeout=4.0)
    async with httpx.AsyncClient() as http, geo:
        try:
            async with asyncio.timeout(2.0):
                print(await geo.run(geocode, http, "1 Main St", deadline=0.5))
        except TimedOutError as exc:  # check first: it is also a TimeoutError
            print("Limitful timeout during", exc.stage)
        except TimeoutError:
            print("our own 2 s budget ran out")


asyncio.run(main())
```

What your cancellation does depends on where the job is:

| The job is | Cancelling the awaiting task |
| --- | --- |
| Waiting to enter a full queue (`Wait` overflow) | Removes it; it never enters (D-034) |
| Queued | Removes it; it never runs (INV-7) |
| Running (`run`, `wrap`, `map`) | The controller cancels the job's task at once, with no grace period. You get `CancelledError` at once, without waiting for the job to unwind. The slot stays held until the task really ends, and the job is reported as `JobFinished(outcome="cancelled")` (D-248) |
| Running inside `slot()` | Interrupts your block, because it is your task |
| Shared by [call coalescing](#call-coalescing) | Only you leave; the job is cancelled when its last caller has gone |

`execution_timeout` cancels the job's task too. Cancellation is cooperative: a
job that suppresses `CancelledError` keeps its slot until it returns, so the
in-flight count stays honest. A cancelled job's outcome is unknown, not
failed: a request may already have reached its server, so make writes
idempotent and reconcile them. Fire-and-forget is "create the task in your own
`TaskGroup`"; it is the same scheduling path, and cancelling that group
cancels the jobs.

## Advisory queries

`can_start_now(**options)` and `estimated_start_at(**options)` help shed load
early. They never reserve capacity and may be stale the moment they return
([D-113](../../decisions.md#d-113-admission-estimation-is-advisory-and-never-reserves-capacity)).

```python
import asyncio

from limitful import RateController


async def render(page: str) -> str:
    await asyncio.sleep(0)
    return page.upper()


async def handle(controller: RateController, page: str) -> tuple[int, str]:
    if not controller.can_start_now():
        estimate = controller.estimated_start_at()
        if estimate is None:  # a rate controller usually cannot compute one honestly
            return 503, "busy"
        if estimate.starts_in > 2.0:
            return 429, f"retry in {estimate.starts_in:.0f}s ({estimate.basis})"
    return 200, await controller.run(render, page)


async def main() -> None:
    async with RateController(2, max_queued=10) as controller:
        print(await handle(controller, "home"))


asyncio.run(main())
```

`estimated_start_at` returns `None` when there is no honest estimate, never a
made-up number ([D-114](../../decisions.md#d-114-estimatedstartat-is-best-effort-and-may-be-absent)).
A `StartEstimate` carries `at` (controller clock), `starts_in` (seconds), and
`basis` (`"computed"` or `"statistical"`).

## Lifecycle

```python
import asyncio

from limitful import ControllerClosedError, RateController


async def resize(image_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with RateController(4, max_queued=100) as images:  # exit drains
        await images.run(resize, "img-1")

    try:
        await images.run(resize, "img-2")
    except ControllerClosedError:
        print("closed controllers refuse new work at once (INV-10)")

    batch = RateController(4, max_queued=100)
    await batch.run(resize, "img-3")
    await batch.aclose(mode="cancel-pending")  # cancels queued and running jobs
    await batch.aclose()  # a drain after cancel-pending changes nothing (D-241)


asyncio.run(main())
```

- `drain` (the default and `__aexit__`) refuses new work, runs everything queued,
  and waits for running jobs. With no `graceful_shutdown_period` there is no
  limit.
- `cancel-pending` refuses new work and fails queued jobs at once with
  `JobCancelledError(stage="queued")`. Running jobs get the
  `graceful_shutdown_period` and are then cancelled; with no period they are
  cancelled at once ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
- `graceful_shutdown_period=` is a constructor option of `RateController`,
  `ThroughputController`, `GroupedRateController`, and
  `DynamicGroupController`: set per controller, never per call, in seconds or as
  a `timedelta`. It has no default, and zero or a negative value is a
  `ValueError`. It counts from the first `aclose` call. When it ends, jobs
  still queued fail with `JobCancelledError(stage="queued")`, jobs still
  running are cancelled, and their callers get
  `JobCancelledError(stage="executing")` at once, while `aclose` keeps waiting
  for the jobs to end.
- `aclose` returns when every job has really ended. A job that suppresses
  `CancelledError` keeps it waiting, and so does a `slot()` block, which runs in
  your task and cannot be cancelled by the controller.
- Cancelling the task that awaits `aclose()` stops that wait only: the
  controller stays closed, and the shutdown and its period go on
  ([PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed)).
- Controllers start no background work before their first submission, so
  `async with` is recommended but not required.
- A repeated `aclose()` awaits the shutdown already in progress and returns when
  it completes. A drain may escalate, never relax:
  `aclose(mode="cancel-pending")` during a drain fails every job still queued with
  `JobCancelledError(stage="queued")`, exactly as if cancel-pending had been
  chosen first: running jobs get what is left of the period, or are cancelled
  at once when there is none. An `aclose()` after cancel-pending changes
  nothing; cancelled jobs are never restored
  ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse),
  [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed)).
- INV-10 says post-shutdown submissions "fail with cancellation". Every binding
  reports that as the `controller-closed` category; Python raises
  `ControllerClosedError` (a `RejectedError`), never `asyncio.CancelledError`,
  which would be indistinguishable from the caller's own cancellation
  ([PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins)).

With a period, shutdown is bounded without further code:

```python
import asyncio

from limitful import JobCancelledError, RateController


async def export(export_id: str, started: asyncio.Event) -> str:
    started.set()
    await asyncio.Event().wait()  # an export that would never finish
    return export_id


async def main() -> None:
    started = asyncio.Event()
    exports = RateController(1, max_queued=10, graceful_shutdown_period=0.1)
    running = asyncio.create_task(exports.run(export, "exp-1", started))
    await started.wait()
    await exports.aclose()  # drains for 0.1 s, then cancels what is still running
    try:
        await running
    except JobCancelledError as exc:
        print("cancelled by shutdown while", exc.stage)  # executing


asyncio.run(main())
```

When the moment to give up is decided at run time, drain first and escalate.
Escalation is the same call with the other mode:

```python
import asyncio

from limitful import RateController

DRAIN_GRACE_SECONDS = 30.0


async def resize(image_id: str) -> None:
    await asyncio.sleep(0)


async def stop(images: RateController) -> None:
    try:
        async with asyncio.timeout(DRAIN_GRACE_SECONDS):
            await images.aclose()  # drain: queued jobs still run
    except TimeoutError:
        # Escalate: queued jobs fail, and with no graceful_shutdown_period the
        # running ones are cancelled at once. This call waits for them to end.
        await images.aclose(mode="cancel-pending")


async def main() -> None:
    images = RateController(4)  # up to 1024 jobs wait (D-240)
    await images.run(resize, "img-1")
    await stop(images)


asyncio.run(main())
```

What shutdown does to *running* work, the question C#
[D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)
raised, is answered for Python by D-248: it cancels after the period, and it
still waits for the work to end.

### Shutting down on a signal

Limitful installs no signal handler and no `atexit` hook, and starts nothing at
import. Shutting down on a signal is the application's choice, made per signal:

| Signal | Usually means | What to do |
| --- | --- | --- |
| `SIGTERM` | A deploy or a stop | `drain`, with a grace period |
| `SIGINT` | Ctrl+C | `drain`; on a second press, `cancel-pending` |
| `SIGABRT` | `abort()` | Nothing: the process may die before any handler runs, so put no cleanup behind it |

```python
import asyncio
import signal
from typing import Literal

from limitful import RateController


async def export(export_id: str) -> str:
    await asyncio.sleep(1)  # stands for a slow call
    return export_id


async def main() -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    exports = RateController(4, max_queued=100, graceful_shutdown_period=25.0)
    closing: set[asyncio.Task[None]] = set()  # the loop holds tasks only weakly
    interrupts = 0

    def close(mode: Literal["drain", "cancel-pending"]) -> None:
        closing.add(loop.create_task(exports.aclose(mode=mode)))
        stop.set()

    def interrupt() -> None:
        nonlocal interrupts
        interrupts += 1
        close("drain" if interrupts == 1 else "cancel-pending")  # a drain may escalate

    loop.add_signal_handler(signal.SIGTERM, close, "drain")
    loop.add_signal_handler(signal.SIGINT, interrupt)
    try:
        async with exports:  # leaving waits for the shutdown to finish
            jobs = [asyncio.create_task(exports.run(export, f"exp-{n}")) for n in range(20)]
            await stop.wait()  # a service runs until it is told to stop
        for result in await asyncio.gather(*jobs, return_exceptions=True):
            print(result)  # an id, or the error that says why there is none
    finally:
        loop.remove_signal_handler(signal.SIGTERM)
        loop.remove_signal_handler(signal.SIGINT)


if __name__ == "__main__":
    asyncio.run(main())
```

- **The period is the controller's, not the signal's.** It is set at
  construction and counts from the first `aclose`, whichever signal caused it.
  After a second Ctrl+C, queued jobs fail at once, but running jobs still get
  what is left of the period before they are cancelled; with no period they are
  cancelled at once ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
- **To make the second Ctrl+C stop everything at once**, give the controller no
  `graceful_shutdown_period` and time `SIGTERM` yourself: in its handler, after
  `close("drain")`, call `loop.call_later(25.0, close, "cancel-pending")`.
- With a handler installed for `SIGINT`, `asyncio.run` no longer turns Ctrl+C
  into a cancellation of the main task, so a job that suppresses
  `CancelledError` keeps the process alive until it is killed. Without a handler
  that cancellation reaches your callers and so their running jobs, which is not
  a drain.
- `loop.add_signal_handler` exists only on Unix event loops and raises
  `NotImplementedError` on Windows, where Ctrl+C arrives through `asyncio.run` as
  task cancellation and `KeyboardInterrupt`; `signal.signal` with
  `loop.call_soon_threadsafe` calling the same functions is the portable route.
- With several controllers, close them in dependency order: first the one whose
  jobs submit to another, then the one they submit to, or the draining jobs are
  refused.

### Shutdown by resource

Drain and cancel-pending mean the same thing for queued work everywhere. What
happens to work that is already **running** differs by utility. On every
resource, `aclose(mode="cancel-pending")`
during a drain escalates it: from then on the cancel-pending column applies,
exactly as if it had been chosen first. `aclose()` after cancel-pending changes
nothing
([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)):

| Resource | `drain` (`async with` exit, `aclose()`) | `aclose(mode="cancel-pending")` | Running work | Callers waiting to enter a full queue (`Wait`) | Submissions after close began |
| --- | --- | --- | --- | --- | --- |
| `RateController`, `ThroughputController`, `GroupedRateController`, `DynamicGroupController` | Runs everything queued, then waits for running jobs; with a `graceful_shutdown_period`, what is left when it ends is cancelled | Queued jobs raise `JobCancelledError(stage="queued")`; running jobs get the period, then are cancelled; with none, at once | Cancelled by shutdown as the two columns say; its callers get `JobCancelledError(stage="executing")` at once, while `aclose` keeps waiting for the jobs to end (D-248). `slot()` blocks are only waited for | `Undecided` ([open item](../../subsystems/queue-and-admission.md#open-items)) | `ControllerClosedError` |
| `AsyncAccumulator`, `WeightedAsyncAccumulator` | Flushes the partial batch, waits for running batches | Queued items raise `JobCancelledError(stage="queued")`; running batches are **cancelled** and their callers get `JobCancelledError(stage="executing")` (D-187); pending compensation is awaited | Cancelled by `cancel-pending` only | `Undecided` (same open item) | `ControllerClosedError` |
| `DeferredRetryQueue` | Pending retries still run, with their backoff | Each pending job ends with `RetryFinished(outcome=Err(JobCancelledError(...)))` | An attempt already running finishes | Not applicable: `submit` rejects when full | `ControllerClosedError` |
| `Probe`, `ProbeScheduler` | Cancels the in-flight read and stops scheduling (nothing is queued); a caller waiting in `refresh()` gets `JobCancelledError(stage="executing")` | Same as drain | The in-flight read is cancelled | Not applicable | `refresh()` raises `ControllerClosedError` |
| `RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization`, `InMemorySynchronization` | Removes this instance's membership and claims, then stops (clean shutdown) | Same as drain | Close every controller using a scope **first** | Not applicable | `scope()` raises `ControllerClosedError` |
| `limitful.sync.LoopThread` (`close()`, sync) | Exits its lifespan on the loop, so the resources it entered drain in their own `async with` order, then stops the thread | Not applicable: use the resources' own modes inside the lifespan | Follows the resources it holds | Not applicable | `call()` raises `ControllerClosedError` |

## Snapshots and events

Every controller has `snapshot()`, a frozen point-in-time value, and
`subscribe(listener)`, which returns a `Subscription`. The common event classes
are `JobQueued`, `JobStarted`, `JobFinished`, `JobRejected`, `CallCoalesced`,
`StateChanged`, and `EffectiveLimitChanged`. See
[observability.md](./observability.md).

## Composition rules

Decorators read outside-in: the top one runs first.

| Order | Effect | Use |
| --- | --- | --- |
| `retry` above `wrap` | Each attempt is a new job: re-admitted, holds no slot during backoff (INV-6) | Almost always, for retried work |
| `wrap` above `retry` | One job, one slot held across every attempt **and every backoff sleep**; the controller cannot see the attempts, so INV-6's no-slot-during-backoff guarantee does not cover them, a start-rate limit does not count the later attempts, and the queue starves | **Usually wrong.** Use it only when one slot must stand for the whole logical operation ([retry-decorator.md](./retry-decorator.md#composition)). Accepted in every binding, with no refusal, warning, or opt-in ([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)) |
| `ThroughputController` above `RateController` | Waits for time permission before taking a concurrency slot | Vendor rate plus a connection cap |
| A controller inside its own job | Deadlock risk: the inner call waits for the slot the outer holds | Never |
| An accumulator's `controller=` around a retrying batch | The borrowed slot is held across backoff, and one start pays for several calls | Usually wrong: pass `policy(gate.wrap(batch))` as the batch instead ([async-accumulator.md](./async-accumulator.md#composition)) |

See [retry-decorator.md](./retry-decorator.md#composition) and
[throughput-controller.md](./throughput-controller.md#composition).

## The shared surface as a type

Helpers that **borrow** a controller (an accumulator's `controller=`, your own
utilities) accept this structural type. It is deliberately the smallest shape
both peers satisfy: a name and `run` without job options. Job options and the
advisory queries are not part of it, because their keyword sets differ (only
`ThroughputController` accepts `cost`, and grouped controllers need a `group`).
Closing is not part of it either: a borrower never closes what it did not create.

```pyi
class Controller(Protocol):
    @property
    def name(self) -> str: ...
    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T: ...
```

`RateController` and `ThroughputController` satisfy it as they are; a grouped
controller does not, because its `run` requires `group=`.

```python
import asyncio

from limitful import Controller, RateController, ThroughputController, TokenBucket


async def warm_cache(gate: Controller, keys: list[str]) -> None:
    async def load(key: str) -> None:
        await asyncio.sleep(0)  # read from the database into the cache

    for key in keys:
        await gate.run(load, key)


async def main() -> None:
    connections = RateController(4, max_queued=50, name="db")
    per_second = ThroughputController(
        20, 1.0, strategy=TokenBucket(capacity=20), max_queued=200, name="pricing-api"
    )
    async with connections, per_second:
        await warm_cache(connections, ["users", "plans"])
        await warm_cache(per_second, ["prices"])


asyncio.run(main())
```

`RateController` and `ThroughputController` also have `wrap`, `slot`, `map`,
`can_start_now`, `estimated_start_at`, `snapshot`, `subscribe`, `options`,
`aclose`, and `async with`, each typed with its own job options.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Submit | Call the wrapper only | `RunAsync` | `run` and `wrap` | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) |
| Input | One object | One reference type | The function's own arguments | [PY-004](./decisions.md#py-004-how-do-application-arguments-reach-the-job) |
| Per-call options | Second argument of the wrapper | Overload | Keywords on `run` and `slot` | [PY-005](./decisions.md#py-005-how-are-per-job-options-attached) |
| Outcomes | `Outcome` values | `Result` values | Exceptions; `capture()` for values | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
| Cancellation | `AbortSignal` passed to the task | Two tokens | Task cancellation; it reaches the job's task (D-248), as does an execution timeout | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
| Block-level limit | — | — | `slot()` | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) |
| Close | `close({ mode })` | `StopAsync` | `aclose(mode=...)`, `async with` | [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed) |
