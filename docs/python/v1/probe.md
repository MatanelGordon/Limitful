# Probe

A `Probe` calls your async read function in the background on an interval and
keeps the latest **successful** value with its age. Consumers (a health
endpoint, an adaptive policy, a dashboard) read the cached value instantly and
decide for themselves whether it is fresh enough. A failed refresh never erases
the last good value ([D-168](../../decisions.md#d-168-probe-retains-the-latest-successful-value-with-freshness-metadata)).

## Quick start

```python
import asyncio

import httpx

from limitful import Probe


async def main() -> None:
    async with httpx.AsyncClient() as http:

        async def payments_healthy() -> bool:
            response = await http.get("https://payments.example.com/health")
            return response.status_code == 200

        async with Probe(payments_healthy, every=5.0) as health:
            await health.refresh()  # optional: wait for the first reading
            current = health.current()
            if current is None:
                print("no reading yet")
            elif current.is_fresh:
                print("payments healthy:", current.value)
            else:
                print(f"stale reading from {current.age:.0f}s ago")


asyncio.run(main())
```

Entering the block starts the first refresh at once; leaving it stops
refreshing ([PY-019](./decisions.md#py-019-what-shape-does-probe-take)).

## How it behaves

- One read at a time per probe: a slow read never overlaps the next one, and
  ticks missed during a slow read collapse into one later refresh (D-169).
- The next refresh is scheduled `every` seconds after the previous one ends.
- `current()` returns `ProbeValue(value, is_fresh, sampled_at, age,
  generation)` or `None` before the first success. It never invents a value.
- `is_fresh` is `age < fresh_for`: a value stops being fresh when it is as old
  as `fresh_for`, which is three intervals unless you set it. The probe reports
  data; it does not decide what stale means for you.
- Each read is cancelled if it exceeds `refresh_timeout` (default: `every`).
- Probes sharing a `ProbeScheduler` share one due-time loop and an optional cap
  on concurrent refreshes ([D-177](../../decisions.md#d-177-probefactory-shares-due-time-scheduling-across-probes)).

Full contract: [Probe](../../utilities/probe.md).

## Recipes

### A readiness endpoint that tolerates brief blips

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response

from limitful import Probe


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    async with httpx.AsyncClient(timeout=2.0) as http:

        async def database_ok() -> bool:
            response = await http.get("http://db-proxy.internal/health")
            return response.is_success

        async with Probe(database_ok, every=5.0, fresh_for=20.0, name="database") as probe:
            app.state.database = probe
            yield


app = FastAPI(lifespan=lifespan)


@app.get("/ready")
async def ready(request: Request) -> Response:
    probe: Probe[bool] = request.app.state.database
    current = probe.current()
    healthy = current is not None and current.is_fresh and current.value
    return Response(status_code=200 if healthy else 503)
```

### One scheduler for many probes

Region status pages are polled on different intervals with at most four
requests at once. `AsyncExitStack` enters and closes them all together.

```python
import asyncio
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack

import httpx

from limitful import Probe, ProbeScheduler


def status_reader(http: httpx.AsyncClient, region: str) -> Callable[[], Awaitable[str]]:
    async def read() -> str:
        response = await http.get(f"https://status.example.com/{region}.json")
        response.raise_for_status()
        return str(response.json()["status"])

    return read


async def main() -> None:
    regions = {"eu-west": 10.0, "us-east": 10.0, "ap-south": 30.0}
    async with httpx.AsyncClient() as http, AsyncExitStack() as stack:
        scheduler = await stack.enter_async_context(ProbeScheduler(max_concurrent_refreshes=4))
        probes = {
            region: await stack.enter_async_context(
                Probe(status_reader(http, region), every=every, scheduler=scheduler)
            )
            for region, every in regions.items()
        }
        await asyncio.gather(*(probe.refresh() for probe in probes.values()))
        for region, probe in probes.items():
            current = probe.current()
            print(region, current.value if current else "unknown")


asyncio.run(main())
```

### Track a vendor's remaining quota for an adaptive policy

```python
import asyncio

import httpx

from limitful import Probe


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://api.vendor.example.com") as http:

        async def remaining_quota() -> int:
            response = await http.head("/v1/quota")
            return int(response.headers.get("X-RateLimit-Remaining", "0"))

        async with Probe(remaining_quota, every=15.0, fresh_for=45.0, refresh_timeout=5.0) as quota:
            await quota.refresh()
            current = quota.current()
            print("remaining:", current.value if current and current.is_fresh else "unknown")


asyncio.run(main())
```

See [adaptive-capacity-policy.md](./adaptive-capacity-policy.md#overclock-with-a-safety-veto-from-a-probe)
for a policy that reads a probe as its safety signal.

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `read` (positional) | `Callable[[], Awaitable[T]]` | **required** | The measurement |
| `every` | `float \| timedelta` | **required** | Time from one refresh's end to the next start |
| `fresh_for` | `float \| timedelta \| None` | `None`: 3 x `every`, so one slow or failed read does not mark a healthy value stale ([D-264](../../decisions.md#d-264-typescript-probe-behavior-timeouts-freshness-and-events) decided this for TypeScript; Python uses the same) | Freshness allowance |
| `refresh_timeout` | `float \| timedelta \| None` | `None`: equal to `every` | Cancels a read that runs too long |
| `scheduler` | `ProbeScheduler \| None` | `None`: a private scheduler | Share due-time scheduling |
| `clock` | `Clock \| None` | loop clock | Time source |
| `name` | `str \| None` | generated | Labels events |
| `ProbeScheduler.max_concurrent_refreshes` | `int \| None` | `None` (unlimited) | Cap across the scheduler's probes |

Not in v1: `history_capacity`, jitter, a fallback value, and explicit
start/stop beyond `async with` (advanced options the spec allows later).

## Errors and outcomes

```python
import asyncio

import httpx

from limitful import Probe


async def main() -> None:
    async with httpx.AsyncClient() as http:

        async def feature_flags() -> dict[str, bool]:
            response = await http.get("https://flags.example.com/v1/flags")
            response.raise_for_status()
            flags: dict[str, bool] = response.json()
            return flags

        async with Probe(feature_flags, every=30.0) as flags:
            try:
                await flags.refresh()  # raises the read's own exception, or TimeoutError
            except (httpx.HTTPError, TimeoutError) as exc:
                print("refresh failed:", exc)
            snapshot = flags.snapshot()
            print(snapshot.consecutive_failures, repr(snapshot.last_failure))  # log, never export
            current = snapshot.current  # the last good value survives a failure
            print(current.value if current else "no flags yet: use defaults")


asyncio.run(main())
```

A failed background refresh is recorded in `snapshot()` and emitted as
`ProbeFailed`; it is not raised anywhere else.

## Cancellation and deadlines

- Leaving `async with` (or `aclose()`) cancels an in-flight read and stops
  scheduling. A caller waiting in `refresh()` at that moment gets
  `JobCancelledError(stage="executing")`, never `asyncio.CancelledError`
  (that one is reserved for the caller's own cancellation); a `refresh()`
  after close raises `ControllerClosedError`. A probe is not a controller; the
  class name is the contract's `controller-closed` category and means "this
  resource is closed" on every Limitful resource.
- Cancelling a caller awaiting `refresh()` stops that caller's wait; the shared
  refresh continues for the probe's sake.
- `refresh_timeout` bounds each read, and every `refresh()` that waits for it.
  At the deadline the read is cancelled, each waiting caller gets its own
  `TimedOutError(stage="execution")` and the failure is recorded, whether or not
  the read has stopped. A later `refresh()` gets the error at once until it has.
- A `refresh()` that arrives while the read is running waits only for what is
  left of that read's time. One whose read waits for the scheduler's cap waits at
  most `refresh_timeout` from the call; the read stays queued and still runs.
- Do not call `aclose()` from inside `read`: closing cancels the running read,
  which is the code that asked for it.
- `read` must not await its own probe's `refresh()`, directly, through another
  task, or through another probe's read: it would wait for itself, so it gets a
  `RuntimeError`. Use `current()` inside a read.
- `read` must let `asyncio.CancelledError` through. A read that swallows it, or
  that never finishes cleaning up, cannot be stopped: `refresh()` still times
  out, but this probe reads nothing more, `aclose()` (the probe's, or its
  scheduler's) does not return, and under `max_concurrent_refreshes` it keeps its
  slot. Closing a scheduler still closes its other probes.

```python
import asyncio

from limitful import Probe


async def slow_read() -> int:
    await asyncio.sleep(10)
    return 1


async def main() -> None:
    async with Probe(slow_read, every=60.0, refresh_timeout=0.5) as probe:
        try:
            await probe.refresh()
        except TimeoutError:
            print("read exceeded refresh_timeout; last good value kept:", probe.current())


asyncio.run(main())
```

## Composition

A controller never triggers or awaits a probe on its admission path; it reads
`current()`, which is synchronous and cached. Probes are inputs to policies, not
gates:

```python
import asyncio

from limitful import Probe, RateController


async def cpu_pressure() -> float:
    await asyncio.sleep(0)
    return 0.4


async def main() -> None:
    async with Probe(cpu_pressure, every=2.0) as cpu, RateController(16, max_queued=200) as work:

        async def job(n: int) -> int:
            await asyncio.sleep(0)
            return n

        reading = cpu.current()
        if reading is not None and reading.is_fresh and reading.value > 0.9:
            print("shedding optional work")
        else:
            print(await work.run(job, 1))


asyncio.run(main())
```

## Observability

`snapshot()` returns a frozen `ProbeSnapshot[T]`:

| Field | Type | Meaning |
| --- | --- | --- |
| `current` | `ProbeValue[T] \| None` | Your value with `is_fresh`, `sampled_at`, `age`, and `generation`; `None` before the first success |
| `last_attempt_at` | `float \| None` | `clock` time of the last refresh attempt |
| `last_failure` | `Exception \| None` | The read's last exception object, exactly as raised |
| `consecutive_failures` | `int` | Failures since the last success |
| `refreshing` | `bool` | A read is in flight |

Reading a snapshot never raises, but not every field is safe to export:
`current.value` is whatever your read returned, and `last_failure` can carry
URLs, hosts, or response bodies. Log those where you would log the read
itself; export only counts, ages, and flags.

```python
import asyncio
from typing import TypeVar

from limitful import LimitfulEvent, Probe, ProbeFailed, ProbeRefreshed, ProbeSnapshot

T = TypeVar("T")


def watch(event: LimitfulEvent) -> None:
    match event:
        case ProbeRefreshed(generation=generation, duration=duration):
            print(f"generation {generation} in {duration:.3f}s")
        case ProbeFailed(error=error, consecutive_failures=count):
            print(f"failure #{count}: {type(error).__name__}")  # the type, not the text
        case _:
            pass


def export_counts(snapshot: ProbeSnapshot[T]) -> dict[str, float]:
    """Numbers only: never the value itself or the exception's message."""
    current = snapshot.current
    counts = {
        "has_value": float(current is not None),
        "fresh": float(current is not None and current.is_fresh),
        "consecutive_failures": float(snapshot.consecutive_failures),
        "refreshing": float(snapshot.refreshing),
    }
    if current is not None:
        counts["age_seconds"] = current.age
        counts["generation"] = float(current.generation)
    return counts


async def read_depth() -> int:
    await asyncio.sleep(0)
    return 42


async def main() -> None:
    async with Probe(read_depth, every=1.0, name="queue-depth") as probe:
        with probe.subscribe(watch):
            await probe.refresh()
        print(probe.name, export_counts(probe.snapshot()))


asyncio.run(main())
```

Events: `ProbeRefreshed(generation, duration)` and
`ProbeFailed(error, consecutive_failures)`. `ProbeFailed.error` is the raw
exception, so the same export rule applies.

## Testing

```python
from limitful import Probe
from limitful.testing import ManualClock, settle


async def test_failure_keeps_the_last_good_value_until_it_goes_stale() -> None:
    clock = ManualClock()
    readings: list[int | Exception] = [10, ConnectionError("down"), ConnectionError("down")]

    async def read() -> int:
        value = readings.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    async with Probe(read, every=5.0, fresh_for=12.0, clock=clock) as probe:
        await settle()
        first = probe.current()
        assert first is not None and first.value == 10 and first.is_fresh

        await clock.advance(5.0)  # refresh fails
        await clock.advance(5.0)  # fails again
        current = probe.current()
        assert current is not None and current.value == 10 and current.is_fresh  # age 10 < 12

        await clock.advance(2.0)
        current = probe.current()
        assert current is not None and not current.is_fresh
        assert probe.snapshot().consecutive_failures == 2
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Construction | `createProbe(read, { every, freshFor, timeout })` | `Probe` | `Probe(read, every=..., fresh_for=..., refresh_timeout=...)` | [PY-019](./decisions.md#py-019-what-shape-does-probe-take) (`timeout` → `refresh_timeout`) |
| Start | Microtask after creation | On start | On `async with` entry | [PY-019](./decisions.md#py-019-what-shape-does-probe-take) |
| Absence | `{ type: "empty" }` | optional | `None` | [PY-019](./decisions.md#py-019-what-shape-does-probe-take) |
| Read context | `{ signal }` argument | token | Task cancellation | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
| Shared scheduling | `ProbeScheduler` | `ProbeFactory` | `ProbeScheduler` | Contract (TS) name |
| `refresh()` failure | `Outcome` | `Result` | Raises the read's exception | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
