# RateController

`RateController` keeps at most `concurrency` jobs running at once and holds the
rest in a bounded queue. It limits **how many run**, not how many start per
second; for that, see [ThroughputController](./throughput-controller.md). The
shared surface (`run`, `wrap`, `slot`, `map`, `JobOptions`, errors, lifecycle)
is described once in [controller.md](./controller.md).

## Quick start

```python
import asyncio

import httpx

from limitful import RateController


async def fetch_weather(http: httpx.AsyncClient, city: str) -> float:
    response = await http.get("https://weather.example.com/now", params={"city": city})
    response.raise_for_status()
    return float(response.json()["temp_c"])


async def main() -> None:
    cities = ["Lisbon", "Oslo", "Lagos", "Lima", "Osaka", "Perth"]
    async with httpx.AsyncClient() as http, RateController(3, max_queued=50) as weather:
        temps = await asyncio.gather(*(weather.run(fetch_weather, http, city) for city in cities))
        print(dict(zip(cities, temps, strict=True)))


asyncio.run(main())
```

At most three requests are in flight; the other three wait in the queue and
start as slots free.

## How it behaves

- `concurrency` is a hard ceiling on running jobs, enforced when a slot is
  acquired (INV-4). An adaptive policy moves the effective limit below it or up
  to it, never above ([D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings)).
- The queue holds at most `max_queued` jobs, 1024 unless you set it. When it
  is full, the default `Reject()` overflow raises `QueueFullError` at once;
  `Wait(max_waiting=n)` lets up to `n` callers wait outside the queue ([D-179](../../decisions.md#d-179-wait-mode-has-a-configurable-bounded-waiting-room)).
- A failing job is isolated: its caller gets the exception, everything else
  continues (INV-12). `RateController` never retries (D-004).
- `cost` is rejected: weighted concurrency is deferred (D-116).
- Started jobs run in tasks the controller owns. Cancelling a caller removes a
  queued job and cancels a running one; the slot stays held until the job's
  task really ends ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
  [PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).

The full contract is [RateController](../../utilities/rate-controller.md) and
[queue and admission](../../subsystems/queue-and-admission.md).

## Recipes

### Share one vendor limit across several calls

The vendor allows 20 concurrent requests per API key, across every endpoint.

```python
import asyncio
from dataclasses import dataclass

import httpx

from limitful import RateController


@dataclass(frozen=True, slots=True)
class Shipment:
    id: str
    status: str


class CarrierClient:
    def __init__(self, http: httpx.AsyncClient, limit: RateController) -> None:
        self._http = http
        self.track = limit.wrap(self._track, name="track")
        self.book = limit.wrap(self._book, name="book")
        self.cancel = limit.wrap(self._cancel, name="cancel")

    async def _track(self, shipment_id: str) -> Shipment:
        response = await self._http.get(f"/shipments/{shipment_id}")
        response.raise_for_status()
        return Shipment(shipment_id, str(response.json()["status"]))

    async def _book(self, order_id: str, weight_kg: float) -> Shipment:
        response = await self._http.post("/shipments", json={"order": order_id, "kg": weight_kg})
        response.raise_for_status()
        return Shipment(str(response.json()["id"]), "booked")

    async def _cancel(self, shipment_id: str) -> None:
        (await self._http.delete(f"/shipments/{shipment_id}")).raise_for_status()


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://api.carrier.example.com") as http,
        RateController(20, max_queued=1_000, name="carrier") as limit,
    ):
        carrier = CarrierClient(http, limit)
        booked = await carrier.book("ord-55", 2.5)
        tracked = await asyncio.gather(*(carrier.track(f"shp-{n}") for n in range(100)))
        print(booked, len(tracked), limit.snapshot().in_flight)


asyncio.run(main())
```

### Keep blocking database writes off the event loop, bounded

`sqlite3` blocks. Run it in a thread with `asyncio.to_thread`, and let the
controller bound how many threads write at once.

```python
import asyncio
import contextlib
import sqlite3
from contextlib import closing
from pathlib import Path

from limitful import RateController

DB = Path("audit.db")


def write_audit_row(actor: str, action: str) -> int:
    # closing() closes the connection; `with connection:` only commits or rolls back.
    with closing(sqlite3.connect(DB)) as connection, connection:
        connection.execute("CREATE TABLE IF NOT EXISTS audit (actor TEXT, action TEXT)")
        cursor = connection.execute("INSERT INTO audit VALUES (?, ?)", (actor, action))
        return cursor.lastrowid or 0


async def audit(actor: str, action: str) -> int:
    write = asyncio.ensure_future(asyncio.to_thread(write_audit_row, actor, action))
    try:
        return await asyncio.shield(write)
    except asyncio.CancelledError:
        while not write.done():  # a second cancellation must not free the slot either
            with contextlib.suppress(asyncio.CancelledError):
                await asyncio.wait({write})
        raise


async def main() -> None:
    async with RateController(2, max_queued=500, name="audit-writer") as writers:
        events = [("ana", "login"), ("li", "export"), ("sam", "delete")]
        ids = await asyncio.gather(*(writers.run(audit, actor, action) for actor, action in events))
        print(ids)  # never more than two writer threads at once


asyncio.run(main())
```

A thread cannot be cancelled. Cancelling `await asyncio.to_thread(...)` ends
the `await` while the `INSERT` runs on, which would free the slot too early, so
the job waits for its thread before it lets the cancellation through. A caller
that is cancelled still hears at once; the slot is held until the thread ends,
and the count of writer threads stays honest. A write that fails after the
cancellation is not reported to anyone unless you read `write.exception()`
before the `raise`.

### Shed load in a web handler before it queues

Reject early with `Retry-After` instead of queueing a request that would wait
longer than the client will. The early check is advisory: it reserves nothing,
so the submission itself can still be rejected or time out, and the handler
maps those outcomes too, never letting them become a 500.

```python
import asyncio

from limitful import JobCancelledError, RateController, RejectedError, TimedOutError, Wait


async def generate_thumbnail(image_id: str) -> bytes:
    await asyncio.sleep(0.01)
    return image_id.encode()


async def thumbnail_endpoint(
    controller: RateController, image_id: str
) -> tuple[int, dict[str, str], bytes]:
    if not controller.can_start_now() and controller.snapshot().queued > 40:
        return 503, {"Retry-After": "2"}, b""  # shed before queueing
    try:
        body = await controller.run(generate_thumbnail, image_id, deadline=1.0)
    except RejectedError:  # queue or waiting room full, deadline unreachable, shutting down
        return 503, {"Retry-After": "2"}, b""
    except JobCancelledError:  # shutdown stopped it, queued or mid-run
        return 503, {"Retry-After": "2"}, b""
    except TimedOutError as exc:
        if exc.stage == "execution":  # it started; the work may be half done
            return 504, {}, b""
        return 503, {"Retry-After": "1"}, b""  # never started: safe for the client to retry
    return 200, {"Content-Type": "image/png"}, body


async def main() -> None:
    async with RateController(
        8,
        max_queued=64,
        overflow=Wait(max_waiting=16),
        pre_admission_timeout=0.5,
        execution_timeout=5.0,
    ) as thumbnails:
        print(await thumbnail_endpoint(thumbnails, "img-9"))


asyncio.run(main())
```

### Bound LLM calls with a start deadline and an execution timeout

```python
import asyncio

import httpx

from limitful import RateController, TimedOutError


async def complete(http: httpx.AsyncClient, prompt: str) -> str:
    response = await http.post("https://llm.example.com/v1/complete", json={"prompt": prompt})
    response.raise_for_status()
    return str(response.json()["text"])


async def main() -> None:
    llm = RateController(
        4, max_queued=200, queue_wait_timeout=30.0, execution_timeout=60.0, name="llm"
    )
    async with httpx.AsyncClient(timeout=None) as http, llm:
        try:
            print(await llm.run(complete, http, "Summarise the incident report", deadline=5.0))
        except TimedOutError as exc:
            print("no answer: timed out during", exc.stage)


asyncio.run(main())
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `concurrency` | `int`, positional or keyword | **required** | Hard ceiling on running jobs |
| `max_queued` | `int` | `1024` ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Queue capacity |
| `overflow` | `Reject \| Wait \| UnboundedWait` | `Reject()` | Full-queue behavior. `Wait(max_waiting=n)` bounds callers waiting outside the queue; `UnboundedWait()` gives up the memory guarantee |
| `pre_admission_timeout` | `float \| timedelta \| None` | `None` | Limit on waiting to enter a full queue (`Wait` overflow) |
| `queue_wait_timeout` | `float \| timedelta \| None` | `None` | Limit on time in the queue; the job is removed when it expires |
| `execution_timeout` | `float \| timedelta \| None` | `None`: no execution timeout (D-240) | Cancels the running job's task when it expires |
| `graceful_shutdown_period` | `float \| timedelta \| None` | `None` | On shutdown, how long running jobs get before they are cancelled; their callers hear at once and `aclose` waits for the jobs to end; must be positive ([controller.md](./controller.md#lifecycle)) |
| `adaptive` | `AdaptiveCapacityPolicy \| None` | `None` (off) | Moves the effective limit, never above `concurrency` ([adaptive-capacity-policy.md](./adaptive-capacity-policy.md)) |
| `classify` | `Callable[[Exception], OutcomeClass] \| None` | `None`: every failure is `"transient-failure"` | Feeds the adaptive policy only |
| `synchronization` | `SynchronizationScope \| None` | `None` | Share the ceiling across processes ([synchronization-provider.md](./synchronization-provider.md)) |
| `clock` | `Clock \| None` | the event loop's monotonic clock | Time source for every timer |
| `name` | `str \| None` | generated | Appears in events, snapshots, and errors |

There is no worker-count sampler: on one event loop a worker count below the
ceiling is only a lower ceiling ([PY-017](./decisions.md#py-017-is-parallelworkers-exposed)).

## Errors and outcomes

```python
import asyncio

import httpx

from limitful import (
    ControllerClosedError,
    InvalidJobOptionsError,
    JobCancelledError,
    QueueFullError,
    RateController,
    TimedOutError,
    WaitingRoomFullError,
)


async def sync_contact(http: httpx.AsyncClient, contact_id: str) -> None:
    (await http.post(f"https://crm.example.com/contacts/{contact_id}/sync")).raise_for_status()


async def sync_one(crm: RateController, http: httpx.AsyncClient, contact_id: str) -> str:
    try:
        await crm.run(sync_contact, http, contact_id)
        return "synced"
    except (QueueFullError, WaitingRoomFullError):
        return "busy: try again later"
    except TimedOutError as exc:
        return f"timed out during {exc.stage}"
    except JobCancelledError as exc:
        if exc.stage == "executing":
            return "stopped by shutdown mid-call: check the CRM"
        return "dropped by shutdown before it was sent"
    except ControllerClosedError:
        return "shutting down"
    except InvalidJobOptionsError as exc:
        return f"bug: {exc.reason}"
    except httpx.HTTPError as exc:  # the job's own failure, unchanged
        return f"CRM error: {exc}"


async def main() -> None:
    async with (
        httpx.AsyncClient() as http,
        RateController(5, max_queued=20, queue_wait_timeout=3.0) as crm,
    ):
        print(await sync_one(crm, http, "c-1"))


asyncio.run(main())
```

Prefer values? `await capture(crm.run(...))` returns `Ok | Err`
([controller.md](./controller.md#values-on-request-capture)).

## Cancellation and deadlines

```python
import asyncio

from limitful import RateController


async def slow_export(export_id: str, started: asyncio.Event, done: list[str]) -> None:
    started.set()
    await asyncio.sleep(1.0)
    done.append(export_id)


async def main() -> None:
    done: list[str] = []
    first_started, second_started = asyncio.Event(), asyncio.Event()
    async with RateController(1, max_queued=10) as exports:
        running = asyncio.create_task(exports.run(slow_export, "exp-1", first_started, done))
        queued = asyncio.create_task(exports.run(slow_export, "exp-2", second_started, done))
        await first_started.wait()  # exp-1 holds the only slot, so exp-2 is queued
        queued.cancel()  # still queued: removed, never runs (INV-7)
        running.cancel()  # already started: its job task is cancelled (D-248)
        outcomes = await asyncio.gather(running, queued, return_exceptions=True)
        assert all(isinstance(o, asyncio.CancelledError) for o in outcomes)  # both, at once
    print(done, second_started.is_set())  # [] False: exp-1 was cancelled; exp-2 never ran


asyncio.run(main())
```

- `deadline=` is the latest acceptable start. `RateController` rejects at
  submission only when it can prove the deadline is unreachable (for example,
  the queue ahead cannot clear in time at the ceiling); otherwise the job is
  removed with `TimedOutError(stage="queue-wait")` if it has not started by then
  ([D-115](../../decisions.md#d-115-deadline-aware-admission-rejects-at-submission-with-controller-bounded-accuracy)).
- Limitful cancels a running job's task in three cases: its caller is cancelled,
  shutdown stops it, or `execution_timeout` expires, which raises
  `TimedOutError(stage="execution")` to the caller. In each case the slot stays
  held until the job actually ends.
- See [controller.md](./controller.md#cancellation-and-deadlines) for how these
  combine with `asyncio.timeout`.

## Composition

```python
import asyncio

import httpx

import limitful
from limitful import RateController, SlidingWindow, ThroughputController, exponential_backoff


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://maps.example.com") as http,
        ThroughputController(50, 1.0, strategy=SlidingWindow(), max_queued=500) as per_second,
        RateController(10, max_queued=500) as in_flight,
    ):

        @limitful.retry(
            attempts=3, backoff=exponential_backoff(base=0.2, maximum=2.0), on=httpx.TransportError
        )
        @per_second.wrap  # wait for a start permit first, holding no connection
        @in_flight.wrap  # then take one of 10 slots for the duration of the call
        async def route(origin: str, destination: str) -> float:
            response = await http.get("/route", params={"from": origin, "to": destination})
            response.raise_for_status()
            return float(response.json()["minutes"])

        print(await route("Porto", "Braga"))


asyncio.run(main())
```

1. **Retry outermost.** Each attempt re-enters admission and the backoff holds
   no slot (INV-6). Retry *inside* `wrap` holds one slot across every
   attempt and backoff sleep: usually wrong, and right only when one slot
   must stand for the whole logical operation
   ([retry-decorator.md](./retry-decorator.md#composition)).
2. **Throughput outside concurrency.** Waiting for a time permit should not
   occupy a connection slot.
3. **Many tenants:** use [`GroupedRateController`](./grouped-rate-controller.md)
   or [`DynamicGroupController`](./dynamic-group-controller.md), not one
   `RateController` per tenant, whose limits would sum past your real ceiling.
4. **Batches:** pass the controller as an accumulator's `controller=` to limit
   concurrent batches. If the batch is retried, pass `policy(controller.wrap(batch))`
   as the batch function instead, so backoff holds no slot
   ([async-accumulator.md](./async-accumulator.md#composition)).

## Observability

```python
import asyncio

from limitful import JobFinished, JobRejected, JobStarted, LimitfulEvent, RateController


def on_event(event: LimitfulEvent) -> None:
    match event:
        case JobStarted(job_id=job_id, queued_for=waited):
            print(f"{job_id} started after {waited * 1000:.0f} ms in queue")
        case JobFinished(job_id=job_id, outcome=outcome, duration=duration):
            print(f"{job_id} {outcome} in {duration:.3f}s")
        case JobRejected(reason=reason):
            print("rejected:", reason)
        case _:
            pass


async def work() -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with RateController(2, max_queued=5, name="reports") as reports:
        with reports.subscribe(on_event):
            await asyncio.gather(*(reports.run(work) for _ in range(4)))
        snapshot = reports.snapshot()
        print(
            snapshot.in_flight,
            snapshot.queued,
            snapshot.totals.succeeded,
            snapshot.effective_concurrency,
        )


asyncio.run(main())
```

`RateControllerSnapshot` fields: `name`, `state`, `concurrency`,
`effective_concurrency`, `in_flight`, `queued`, `waiting_for_queue`,
`max_queued`, `totals` (`accepted`, `started`, `succeeded`, `failed`,
`rejected`, `cancelled`, `timed_out`), and `synchronization`. Events:
`JobQueued`, `JobStarted`, `JobFinished`, `JobRejected`, `CallCoalesced`,
`StateChanged`, `EffectiveLimitChanged`. See
[observability.md](./observability.md).

## Testing

Gate jobs with `asyncio.Event`, drive time with `ManualClock`, and assert the
observed peak, never a sleep.

```python
import asyncio

import pytest

from limitful import QueueFullError, RateController, TimedOutError
from limitful.testing import ManualClock, settle


async def test_ceiling_queue_and_queue_wait_timeout() -> None:
    clock = ManualClock()
    gate = asyncio.Event()
    running = peak = 0

    async def job() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await gate.wait()
        running -= 1

    async with RateController(2, max_queued=1, queue_wait_timeout=5.0, clock=clock) as controller:
        started = [asyncio.create_task(controller.run(job)) for _ in range(2)]
        queued = asyncio.create_task(controller.run(job))
        try:
            await settle()
            assert peak == 2
            with pytest.raises(QueueFullError):
                await controller.run(job)  # 2 running + 1 queued = full

            await clock.advance(4.999)
            assert not queued.done()  # just before the boundary
            await clock.advance(0.001)
            with pytest.raises(TimedOutError) as timed_out:
                await queued
            assert timed_out.value.stage == "queue-wait"
        finally:
            gate.set()  # a failed assertion must not leave drain waiting forever
        await asyncio.gather(*started)
    assert peak == 2
```

More patterns: [testing.md](./testing.md).

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Construction | `createRateController({ concurrency, maxQueued })` | `RateController.Create(fn, concurrency)` / `RateLimiter.Create` | `RateController(concurrency)`; `max_queued=` is optional (default 1024) | [PY-003](./decisions.md#py-003-one-controller-resource-or-a-controller-plus-a-shared-limiter), [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Submission | Wrapped function only | `RunAsync` | `run`, `wrap`, `slot`, `map` | [PY-002](./decisions.md#py-002-what-is-the-primary-entry-point) |
| Worker-count sampler | None | Yes | None | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) |
| Caller cancellation while running | Settles the caller; task sees an aborted signal | Caller gets `CancelledError(Running)`; the task's token is cancelled (D-248) | Caller gets `CancelledError`; the job's task is cancelled | [PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop), D-248 |
| Failures | `Outcome` | `Result` | Exceptions, `capture()` | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
| `cost` | Type error and runtime error | Rejected | Excluded from `RateJobOptions`; runtime `InvalidJobOptionsError` | [PY-005](./decisions.md#py-005-how-are-per-job-options-attached) |
| Durations | Milliseconds | `TimeSpan` | Seconds or `timedelta` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
