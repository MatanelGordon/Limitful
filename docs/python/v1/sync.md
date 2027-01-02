# Using Limitful from synchronous code

Limitful's core is async ([PY-015](./decisions.md#py-015-what-does-sync-code-do-on-day-one)).
Synchronous code (scripts, Flask, Django, Celery) still gets a real, shared
limit on day one through the bridge that ships in core,
`limitful.sync.LoopThread`: **one event loop per process in a background
thread**, your controllers and clients created there, and sync threads that
submit work to it. Each sync call blocks only its own thread; every thread
shares one budget.

```text
 Flask/Django/Celery threads ──bridge.call()──▶ loop thread: RateController ──▶ httpx / DB / API
          (block until done)                    (one budget per process)
```

Never call `asyncio.run()` per request: each call would get a new loop and a new
controller, so nothing would be limited across calls.

## Scripts: make `main` async

A script owns its whole process, so the simplest correct shape is one
`asyncio.run` at the top. No bridge is needed.

```python
import asyncio
import csv
from pathlib import Path

import httpx

from limitful import Ok, RateController


async def main() -> None:
    with Path("customers.csv").open(newline="") as file:
        emails = [row["email"] for row in csv.DictReader(file)]
    async with httpx.AsyncClient() as http, RateController(10, max_queued=100) as mail:

        async def send_welcome(email: str) -> None:
            response = await http.post(
                "https://mail.example.com/send", json={"to": email, "template": "welcome"}
            )
            response.raise_for_status()

        async with mail.map(send_welcome, emails, capture=True) as outcomes:
            sent = sum([1 async for outcome in outcomes if isinstance(outcome, Ok)])
        print(f"sent {sent} of {len(emails)}")


if __name__ == "__main__":
    asyncio.run(main())
```

## The bridge: `limitful.sync.LoopThread`

You describe your async resources once, as an async context manager called a
**lifespan** (the same idea as a FastAPI or Starlette lifespan). The bridge
runs it on its own loop the first time you use it, and exits it when you close
the bridge, so the order you wrote in `async with` is the shutdown order:
controllers drain before the clients their jobs use are closed.

Here sixteen worker threads look up orders, and at most five lookups are in
flight across all of them:

```python
import csv
from collections.abc import AsyncGenerator
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx

from limitful import RateController, RejectedError, TimedOutError
from limitful.sync import LoopThread


@dataclass(frozen=True, slots=True)
class Orders:
    http: httpx.AsyncClient
    limit: RateController


@asynccontextmanager
async def orders_lifespan() -> AsyncGenerator[Orders]:
    # Runs on the bridge's loop. Leaving it drains `limit`, then closes `http`.
    async with (
        httpx.AsyncClient(base_url="https://orders.example.com") as http,
        RateController(5, max_queued=200, queue_wait_timeout=10.0, name="orders") as limit,
    ):
        yield Orders(http, limit)


async def fetch_status(http: httpx.AsyncClient, order_id: str) -> str:
    response = await http.get(f"/orders/{order_id}")
    response.raise_for_status()
    return str(response.json()["status"])


def main() -> None:
    with Path("orders.csv").open(newline="") as file:
        order_ids = [row["order_id"] for row in csv.DictReader(file)]

    with LoopThread(orders_lifespan, name="orders-bridge") as bridge:  # closes (drains) on exit

        def order_status(order_id: str) -> str:
            orders = bridge.resources  # started on first use, shared by every thread
            try:
                return bridge.call(orders.limit.run, fetch_status, orders.http, order_id)
            except RejectedError:
                return "busy: queue full"
            except TimedOutError as exc:
                return f"timed out during {exc.stage}"
            except httpx.HTTPError as exc:
                return f"error: {exc}"

        with ThreadPoolExecutor(max_workers=16) as pool:
            for order_id, status in zip(order_ids, pool.map(order_status, order_ids), strict=True):
                print(order_id, status)


if __name__ == "__main__":
    main()
```

| Member | What it does |
| --- | --- |
| `LoopThread(lifespan, /, *, name="limitful-loop")` | Stores the lifespan factory. **Starts nothing**: safe at import time and before a fork |
| `bridge.resources` | What the lifespan yielded. The first use in a process starts the daemon loop thread and enters the lifespan there |
| `bridge.call(fn, /, *args, timeout=None)` | Runs `await fn(*args)` on the loop and blocks the calling thread until it ends. Starts the bridge if needed |
| `bridge.submit(fn, /, *args)` | The same without blocking: returns a `concurrent.futures.Future` (for tests and fan-out from sync code) |
| `bridge.close()` | Exits the lifespan on the loop (its `async with` order is the drain order), stops the loop, joins the thread. Idempotent |
| `with LoopThread(...) as bridge:` | Calls `close()` on exit |

`fn` is a function and its positional arguments, never a coroutine object,
exactly as with `controller.run`: bind keyword arguments with
`functools.partial`.

## Close it before the interpreter starts to exit

Closing is what drains your queues, so close the bridge while the program is
still running: with `with LoopThread(...) as bridge:` around the program's main
code, or from the shutdown hook of whatever runs your code.

| Your code runs in | Close the bridge from |
| --- | --- |
| A script, cron job or management command | `with LoopThread(...) as bridge:` around its main code |
| Flask or Django under Gunicorn | the `worker_exit` server hook ([Flask](#flask)) |
| Flask's development server | `with app.extensions["limitful"]:` around `app.run()` |
| A Celery prefork pool | the `worker_process_shutdown` signal ([Celery](#celery)) |
| A Celery `threads` or `solo` pool | the `worker_shutdown` signal ([Celery](#celery)) |

**Do not rely on `atexit.register(bridge.close)`: it is too late.** Python
shuts its thread pools down *before* it runs `atexit` callbacks. The drain
still starts, but every job in it that needs a thread fails with `RuntimeError:
cannot schedule new futures after shutdown` (or `can't register
atexit after shutdown` in a process that had not used a thread pool yet). That
is every job that uses `asyncio.to_thread` or `loop.run_in_executor` with the default executor,
and every host name lookup, which asyncio also runs in a thread, so opening a
new connection to a named host fails too.

A drain also needs time. A server that stops a worker gives it a limited one
(Gunicorn: `graceful_timeout`) and then kills it. Give the controller a
`graceful_shutdown_period` shorter than that when jobs can be slow.

## Flask

Create the bridge in your app factory. It starts on the first request each
worker process serves, so Gunicorn's `--preload` (which imports the app in the
master and then forks) needs no special handling: a forked worker never uses
the master's loop, it starts its own.

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from flask import Flask, jsonify
from flask.typing import ResponseReturnValue

from limitful import RateController, RejectedError, TimedOutError
from limitful.sync import LoopThread


@dataclass(frozen=True, slots=True)
class Fx:
    http: httpx.AsyncClient
    rates: RateController


@asynccontextmanager
async def fx_lifespan() -> AsyncGenerator[Fx]:
    async with (
        httpx.AsyncClient(base_url="https://fx.example.com") as http,
        RateController(8, max_queued=200, queue_wait_timeout=2.0, name="fx") as rates,
    ):
        yield Fx(http, rates)


async def fetch_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


def create_app() -> Flask:
    app = Flask(__name__)
    bridge = LoopThread(fx_lifespan, name="fx-bridge")  # starts on first use, per worker
    app.extensions["limitful"] = bridge

    @app.get("/rates/<currency>")
    def rate(currency: str) -> ResponseReturnValue:
        fx = bridge.resources
        try:
            # Blocks this request thread only; every thread shares the budget.
            value = bridge.call(fx.rates.run, fetch_rate, fx.http, currency)
        except RejectedError:
            return jsonify(error="busy, retry shortly"), 503
        except TimedOutError as exc:
            return jsonify(error=f"timed out during {exc.stage}"), 504
        return jsonify(currency=currency, rate=value)

    return app


app = create_app()
```

Limitful registers nothing behind your back, so close the bridge when Gunicorn
stops a worker. `worker_exit` runs in the worker process before its interpreter
exits; put it in `gunicorn.conf.py` (loaded by Gunicorn, importing your app
module, so it does not run on its own):

<!-- dx: fragment -->
```python
def worker_exit(server, worker):
    from shop.web import app

    app.extensions["limitful"].close()  # drains the controller, then closes the client
```

With several Gunicorn worker *processes*, each process has its own budget. For
one budget across processes, add
[Redis synchronization](./redis-synchronization.md) to the controller.

## Django

Put the bridge in a small module your views import. A module-level bridge is
fine: nothing starts at import, and each process starts its own on first use.
Sync views work under WSGI and ASGI alike.

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from django.http import HttpRequest, JsonResponse

from limitful import RateController, RejectedError, TimedOutError
from limitful.sync import LoopThread


@dataclass(frozen=True, slots=True)
class Shipping:
    http: httpx.AsyncClient
    quotes: RateController


@asynccontextmanager
async def shipping_lifespan() -> AsyncGenerator[Shipping]:
    async with (
        httpx.AsyncClient(base_url="https://carrier.example.com") as http,
        RateController(5, max_queued=100, queue_wait_timeout=3.0, name="shipping") as quotes,
    ):
        yield Shipping(http, quotes)


bridge = LoopThread(shipping_lifespan, name="shipping-bridge")  # closed by gunicorn.conf.py, below


async def quote_shipping(http: httpx.AsyncClient, postcode: str) -> float:
    response = await http.get("/quote", params={"to": postcode})
    response.raise_for_status()
    return float(response.json()["price"])


def shipping_quote(request: HttpRequest, postcode: str) -> JsonResponse:
    shipping = bridge.resources
    try:
        price = bridge.call(shipping.quotes.run, quote_shipping, shipping.http, postcode)
    except RejectedError:
        return JsonResponse({"error": "busy"}, status=503)
    except TimedOutError as exc:
        return JsonResponse({"error": f"timed out during {exc.stage}"}, status=504)
    return JsonResponse({"postcode": postcode, "price": price})
```

Django has no shutdown hook of its own, so use your server's. With Gunicorn,
in `gunicorn.conf.py`:

<!-- dx: fragment -->
```python
def worker_exit(server, worker):
    from shop.shipping import bridge

    bridge.close()
```

A management command that uses the bridge closes it itself, with `with bridge:`
around the body of `handle`. Under another server, call `bridge.close()` from
that server's per-worker shutdown hook, not from `atexit`
([why](#close-it-before-the-interpreter-starts-to-exit)). Async
Django views under an ASGI server can `await quotes.run(...)` directly,
provided the controller is created inside that server's loop; never call
`bridge.call` from async code, which would block its loop. Under WSGI, async
views run in a fresh loop per request, so they use the bridge too.

## Celery

A prefork worker process starts its bridge on its first task, after the fork,
and closes it through `worker_process_shutdown`. Only a prefork pool sends that
signal. The `threads` and `solo` pools run tasks in the worker itself, which
sends `worker_shutdown` after its pool has stopped, so connect both.

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from celery import Celery
from celery.signals import worker_process_shutdown, worker_shutdown

from limitful import RateController
from limitful.sync import LoopThread

app = Celery("geo", broker="redis://localhost:6379/1")


@dataclass(frozen=True, slots=True)
class Geo:
    http: httpx.AsyncClient
    geocoder: RateController


@asynccontextmanager
async def geo_lifespan() -> AsyncGenerator[Geo]:
    async with (
        httpx.AsyncClient(base_url="https://geo.example.com") as http,
        RateController(10, max_queued=1_000, name="geocoder") as geocoder,
    ):
        yield Geo(http, geocoder)


bridge = LoopThread(geo_lifespan, name="geocoder-bridge")


@worker_process_shutdown.connect  # prefork: sent in each child process
@worker_shutdown.connect  # threads and solo pools: there are no child processes
def stop_limits(**kwargs: object) -> None:
    bridge.close()  # drains in-flight geocodes, then closes the client


async def geocode(http: httpx.AsyncClient, address: str) -> tuple[float, float]:
    response = await http.get("/search", params={"q": address})
    response.raise_for_status()
    hit = response.json()[0]
    return float(hit["lat"]), float(hit["lon"])


@app.task
def geocode_address(address: str) -> tuple[float, float]:
    geo = bridge.resources
    return bridge.call(geo.geocoder.run, geocode, geo.http, address)
```

The limit is per worker process, and a prefork process runs one task at a
time. With `--concurrency=4`, this task (one `bridge.call` per task) puts at
most **4** geocodes in flight on the host, so
`RateController(10, max_queued=1_000)` never binds here. A per-process
controller starts to matter when a task fans out (for example `bridge.call` on
a function that uses `geocoder.map(...)` over many addresses) or with a
threaded pool. For one limit across the whole fleet, add
[Redis synchronization](./redis-synchronization.md).

## Already using anyio's `BlockingPortal`?

If your application already runs an anyio blocking portal, you do not need a
second loop thread: create the controller through the portal and call it the
same way.

```python
import httpx
from anyio.from_thread import start_blocking_portal

from limitful import RateController


async def fetch_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"https://fx.example.com/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


def eur_rate() -> float:
    with start_blocking_portal(backend="asyncio") as portal:
        http = portal.call(httpx.AsyncClient)
        rates = portal.call(lambda: RateController(4, max_queued=100, name="fx"))
        try:
            return portal.call(rates.run, fetch_rate, http, "EUR")
        finally:
            portal.call(rates.aclose)  # drain first: running jobs may still use the client
            portal.call(http.aclose)


print(eur_rate())
```

The portal gives you no lazy start, no per-process restart after a fork, and
no single place that owns shutdown order; `LoopThread` adds exactly those.

## What `LoopThread` guarantees

- **Nothing before first use.** Constructing it starts no thread and enters no
  lifespan, so a module-level or app-factory bridge is safe at import time.
- **One loop per process.** The first `resources`, `call`, or `submit` in a
  process starts a daemon loop thread and enters the lifespan on it. If the
  process was forked after the bridge started (Gunicorn `--preload`, Celery
  prefork, `multiprocessing` with fork), the child starts its own loop and
  lifespan on its first use and never touches the parent's. Many threads may
  use one bridge at once; the first use is serialized.
- **The caller's thread is the only thing that blocks.** `call` waits for the
  coroutine on the loop thread; other threads keep submitting.
- **A sync timeout cancels the call.** `call(..., timeout=5.0)` raises the
  builtin `TimeoutError` after five seconds and cancels the coroutine on the
  loop: a job still queued is removed and never runs (INV-7), and a job already
  running has its task cancelled ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
  A write may already have reached its server, so reconcile it. A
  `TimedOutError` from Limitful is also a `TimeoutError`, so catch it first
  when you need to tell them apart.
- **Errors arrive unchanged.** Whatever `await fn(*args)` raises is raised
  from `call` (or set on the `submit` future), with its traceback.
- **Close drains in your order.** `close()` exits the lifespan on the loop, so
  `async with (client, controller)` drains the controller before the client
  closes, then stops the loop and joins the thread. It is idempotent; a later
  `call` or `resources` raises `ControllerClosedError`.
- **No hidden registration.** The thread is a daemon and the bridge registers
  no `atexit` hook or signal handler: close it from a shutdown hook or with
  `with` ([where](#close-it-before-the-interpreter-starts-to-exit)). A process
  that exits without closing loses whatever was still queued, as any process
  exit does (INV-14).
- **Never from its own loop.** `call` from code already running on the
  bridge's loop would wait for itself; it raises `RuntimeError` instead. Async
  code awaits the controller directly.

## Testing

A sync test can drive time exactly as an async one does: the `ManualClock`
goes to the controller inside the lifespan, and the test steps it through the
bridge. `submit` starts calls without blocking the test thread.

```python
import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from limitful import RateController, TimedOutError
from limitful.sync import LoopThread
from limitful.testing import ManualClock, settle


async def new_gate() -> asyncio.Event:
    return asyncio.Event()  # created on the bridge's loop, used only there


async def open_gate(gate: asyncio.Event) -> None:
    gate.set()


def test_a_sync_caller_sees_the_queue_wait_timeout() -> None:
    clock = ManualClock()

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[RateController]:
        async with RateController(
            1, max_queued=1, queue_wait_timeout=2.0, clock=clock, name="quotes"
        ) as quotes:
            yield quotes

    with LoopThread(lifespan) as bridge:
        quotes = bridge.resources
        gate = bridge.call(new_gate)
        running = bridge.submit(quotes.run, gate.wait)  # takes the only slot
        queued = bridge.submit(quotes.run, gate.wait)  # waits in the queue behind it
        try:
            bridge.call(settle)  # both submissions reached the controller
            bridge.call(clock.advance, 1.999)
            assert not queued.done()
            bridge.call(clock.advance, 0.001)  # the queue-wait timeout fires at exactly 2 s
            error = queued.exception(timeout=0)  # already settled: no waiting
            assert isinstance(error, TimedOutError) and error.stage == "queue-wait"
        finally:
            bridge.call(open_gate, gate)  # never leave the running job blocked
            bridge.call(settle)
        assert running.result(timeout=0) is True
```

`advance` settles the loop before it returns, so by the time `bridge.call`
comes back every consequence of that step has happened; `timeout=0` only
asserts it, it never waits.

## What the bridge changes, and what it does not

- Behavior is the async behavior: same queue, same errors, same cancellation
  rule. A sync caller that gives up (a timeout) cancels its call, queued or
  running (D-248).
- Controllers are not thread-safe; always reach them through the bridge, which
  runs everything on its loop thread.
- Blocking work inside a job still blocks the loop thread. Use
  `asyncio.to_thread` inside the job for blocking calls.
- `LoopThread` is the only sync piece in core. A threaded twin of the
  controllers (`limitful.sync.RateController`) is not part of v1; demand for it
  would reopen [PY-015](./decisions.md#py-015-what-does-sync-code-do-on-day-one).
