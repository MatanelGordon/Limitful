# Integrations

Limitful plugs into the libraries Python services already use. Redis,
OpenTelemetry, and Prometheus ship as extras because they carry real logic;
everything else is a short, complete recipe you copy and own
([PY-023](./decisions.md#py-023-how-are-integrations-packaged)).

| Library | How | Section |
| --- | --- | --- |
| httpx | A transport that admits each request | [httpx](#httpx) |
| aiohttp | Client middleware (aiohttp 3.12+) | [aiohttp](#aiohttp) |
| FastAPI | Lifespan, `Depends`, exception handlers | [FastAPI](#fastapi) |
| Starlette (any ASGI app) | Pure ASGI load-shedding middleware | [Starlette and ASGI](#starlette-and-asgi) |
| redis-py asyncio | `limitful[redis]` | [redis-py](#redis-py) |
| logging, structlog | Event listeners | [observability.md](./observability.md#log-with-the-standard-library) |
| OpenTelemetry (not built in v1) | `limitful[otel]` | [observability.md](./observability.md#opentelemetry) |
| prometheus_client | `limitful[prometheus]` | [observability.md](./observability.md#prometheus) |
| stamina, tenacity | Decorate a wrapped function | [stamina and tenacity](#stamina-and-tenacity) |
| Flask, Django, Celery, scripts | `limitful.sync.LoopThread` | [sync.md](./sync.md) |

> **Streaming bodies.** HTTP client seams (an httpx transport, aiohttp
> middleware) return as soon as **headers** arrive. If the slot were released
> there, a streamed body would download outside the limit. The recipes below
> read the body inside the job, so the slot covers the whole exchange and a
> response cut short or discarded by a cancellation holds no pooled connection.
> For true streaming, use `async with controller.slot():` around
> `client.stream(...)` instead.

## httpx

```python
import asyncio

import httpx

from limitful import RateController


class ControlledTransport(httpx.AsyncBaseTransport):
    """Admit every request through a Limitful controller; the body is read inside the slot."""

    def __init__(
        self, controller: RateController, inner: httpx.AsyncBaseTransport | None = None
    ) -> None:
        self._controller = controller
        self._inner = inner or httpx.AsyncHTTPTransport()

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        return await self._controller.run(self._send, request)

    async def _send(self, request: httpx.Request) -> httpx.Response:
        response = await self._inner.handle_async_request(request)
        try:
            await response.aread()
        except BaseException:
            await response.aclose()
            raise
        return response

    async def aclose(self) -> None:
        await self._inner.aclose()


async def main() -> None:
    github = RateController(10, max_queued=500, name="github")
    transport = ControlledTransport(github)
    # Enter the client first and the controller second: on the way out the
    # controller drains its running requests before the client closes.
    async with (
        httpx.AsyncClient(base_url="https://api.github.com", transport=transport) as http,
        github,
    ):
        responses = await asyncio.gather(
            *(http.get(f"/repos/python/cpython/issues/{n}") for n in range(1, 30))
        )
        print([response.status_code for response in responses])


asyncio.run(main())
```

Every request made by this client, from anywhere in your code, shares the
limit. `QueueFullError` and the other Limitful errors propagate out of
`http.get(...)` like any transport error.

**Exit order matters.** A request runs in a task the controller owns. Shutdown
lets running requests finish, within the `graceful_shutdown_period` if you set
one, and a cancelled request takes a moment to close after its caller has
moved on ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)). Construct
the controller before the client when the client needs it, but **enter** the
client first and the controller second, so the controller's drain finishes
before the client closes, on normal and exceptional exit alike. Every recipe
on this page follows that order.

For a large download, keep streaming and hold the slot yourself:

```python
import asyncio
from pathlib import Path

import httpx

from limitful import RateController


async def download(
    controller: RateController, http: httpx.AsyncClient, url: str, target: Path
) -> int:
    written = 0
    # slot() is inline: cancelling the caller closes the stream cleanly.
    async with controller.slot(), http.stream("GET", url) as response:
        response.raise_for_status()
        with target.open("wb") as file:  # small local writes; offload them for slow disks
            async for chunk in response.aiter_bytes():
                written += file.write(chunk)
    return written


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(3, max_queued=50) as downloads:
        print(
            await download(
                downloads,
                http,
                "https://downloads.example.com/dataset.parquet",
                Path("dataset.parquet"),
            )
        )


asyncio.run(main())
```

## aiohttp

aiohttp 3.12 added client middleware. Its documentation stresses that order
matters; put this limit after any retry middleware so each retry is re-admitted.

```python
import asyncio

import aiohttp
from aiohttp import ClientHandlerType, ClientRequest, ClientResponse

from limitful import RateController


def limited(controller: RateController) -> aiohttp.ClientMiddlewareType:
    async def middleware(request: ClientRequest, handler: ClientHandlerType) -> ClientResponse:
        async def send() -> ClientResponse:
            response = await handler(request)
            # Read the body inside the slot; the connection goes back to the pool.
            await response.read()
            return response

        return await controller.run(send)

    return middleware


async def main() -> None:
    weather = RateController(8, max_queued=200, name="weather")
    async with (
        aiohttp.ClientSession(middlewares=(limited(weather),)) as session,
        weather,  # entered last, so it drains before the session closes
        session.get("https://weather.example.com/now", params={"city": "Lisbon"}) as response,
    ):
        print(response.status, await response.json())


asyncio.run(main())
```

## FastAPI

Create controllers in the lifespan (inside the server's event loop), read them
through `Depends`, and turn Limitful's rejections into HTTP answers once.

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse

from limitful import JobCancelledError, RateController, RejectedError, TimedOutError


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    async with (
        httpx.AsyncClient(base_url="https://inventory.internal") as http,
        RateController(32, max_queued=256, queue_wait_timeout=2.0, name="inventory") as inventory,
    ):
        app.state.http = http
        app.state.inventory = inventory
        yield  # leaving the block drains in-flight inventory calls on shutdown


app = FastAPI(lifespan=lifespan)


@app.exception_handler(RejectedError)
async def on_rejected(request: Request, exc: RejectedError) -> JSONResponse:
    return JSONResponse(
        {"detail": "busy, retry shortly"}, status_code=503, headers={"Retry-After": "1"}
    )


@app.exception_handler(TimedOutError)
async def on_timed_out(request: Request, exc: TimedOutError) -> JSONResponse:
    status = 503 if exc.stage != "execution" else 504
    return JSONResponse({"detail": f"timed out during {exc.stage}"}, status_code=status)


@app.exception_handler(JobCancelledError)
async def on_cancelled(request: Request, exc: JobCancelledError) -> JSONResponse:
    return JSONResponse({"detail": "shutting down"}, status_code=503)


def inventory_controller(request: Request) -> RateController:
    controller: RateController = request.app.state.inventory
    return controller


def inventory_http(request: Request) -> httpx.AsyncClient:
    client: httpx.AsyncClient = request.app.state.http
    return client


Inventory = Annotated[RateController, Depends(inventory_controller)]
InventoryHttp = Annotated[httpx.AsyncClient, Depends(inventory_http)]


async def stock_level(http: httpx.AsyncClient, sku: str) -> int:
    response = await http.get(f"/stock/{sku}")
    response.raise_for_status()
    return int(response.json()["available"])


@app.get("/products/{sku}/stock")
async def get_stock(sku: str, inventory: Inventory, http: InventoryHttp) -> dict[str, int]:
    return {"available": await inventory.run(stock_level, http, sku, deadline=0.5)}
```

- The lifespan enters the client first and the controller second, so shutdown
  drains inventory calls while the client is still open.
- In tests, `with TestClient(app):` runs the lifespan per test, so each test
  gets fresh controllers on its own loop.

### Client disconnects

A client disconnect is **not** a cancellation by itself. Starlette and FastAPI
run an ordinary endpoint to completion even after the client has gone; nothing
reads the `http.disconnect` message, and neither `run` nor `slot()` watches a
socket. Limitful's guarantees about caller cancellation (a queued call is
removed; a started call is cancelled, D-248) apply only once something
actually cancels the awaiting task.

To make a disconnect cancel the work, watch for it yourself. For an endpoint
without a request body, the watcher can own `receive`:

```python
import asyncio
from collections.abc import Coroutine
from typing import Annotated, Any, TypeVar

import httpx
from fastapi import Depends, FastAPI, Request, Response

from limitful import RateController

T = TypeVar("T")
app = FastAPI()


class ClientDisconnectedError(Exception):
    pass


async def wait_for_disconnect(request: Request) -> None:
    # Body-free endpoint only: this task is the single reader of `receive`.
    while (await request.receive())["type"] != "http.disconnect":
        pass


async def unless_disconnected(request: Request, work: Coroutine[Any, Any, T]) -> T:
    job = asyncio.create_task(work)
    disconnect = asyncio.create_task(wait_for_disconnect(request))
    try:
        await asyncio.wait((job, disconnect), return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        job.cancel()  # asyncio.wait does not cancel what it waits for
        raise
    finally:
        disconnect.cancel()
    if not job.done():
        job.cancel()  # queued: removed for good; started: its job task is cancelled (D-248)
        await asyncio.wait({job})  # the caller side settles at once in both cases
        raise ClientDisconnectedError
    return job.result()


@app.exception_handler(ClientDisconnectedError)
async def on_disconnected(request: Request, exc: ClientDisconnectedError) -> Response:
    return Response(status_code=499)  # nobody is listening; this only labels the access log


def inventory_controller(request: Request) -> RateController:
    controller: RateController = request.app.state.inventory
    return controller


def inventory_http(request: Request) -> httpx.AsyncClient:
    client: httpx.AsyncClient = request.app.state.http
    return client


async def stock_level(http: httpx.AsyncClient, sku: str) -> int:
    response = await http.get(f"/stock/{sku}")
    response.raise_for_status()
    return int(response.json()["available"])


@app.get("/products/{sku}/stock")
async def get_stock(
    sku: str,
    request: Request,
    inventory: Annotated[RateController, Depends(inventory_controller)],
    http: Annotated[httpx.AsyncClient, Depends(inventory_http)],
) -> dict[str, int]:
    available = await unless_disconnected(request, inventory.run(stock_level, http, sku))
    return {"available": available}
```

An endpoint that reads a body needs a single receive owner instead: one task
reads every message, forwards `http.request` chunks to the body consumer, and
cancels the work on `http.disconnect`. Two readers of `receive` would steal
each other's messages. Do not tie a call to the disconnect when it must finish
once started, such as a payment: cancelling it leaves its outcome unknown.

Test the two cases separately: one never runs, the other runs and is stopped.
The helper is repeated so the test module runs on its own:

```python
import asyncio
from collections.abc import Coroutine
from typing import Any, TypeVar

import pytest
from starlette.requests import Request
from starlette.types import Message

from limitful import JobFinished, JobStarted, LimitfulEvent, RateController
from limitful.testing import settle

T = TypeVar("T")


class ClientDisconnectedError(Exception):
    pass


async def wait_for_disconnect(request: Request) -> None:
    while (await request.receive())["type"] != "http.disconnect":
        pass


async def unless_disconnected(request: Request, work: Coroutine[Any, Any, T]) -> T:
    job = asyncio.create_task(work)
    disconnect = asyncio.create_task(wait_for_disconnect(request))
    try:
        await asyncio.wait((job, disconnect), return_when=asyncio.FIRST_COMPLETED)
    except asyncio.CancelledError:
        job.cancel()  # asyncio.wait does not cancel what it waits for
        raise
    finally:
        disconnect.cancel()
    if not job.done():
        job.cancel()
        await asyncio.wait({job})
        raise ClientDisconnectedError
    return job.result()


def request_that_disconnects(gone: asyncio.Event) -> Request:
    async def receive() -> Message:
        await gone.wait()
        return {"type": "http.disconnect"}

    return Request({"type": "http", "method": "GET", "path": "/", "headers": []}, receive)


async def lookup(release: asyncio.Event) -> int:
    await release.wait()
    return 7


@pytest.mark.asyncio
async def test_disconnect_while_queued_removes_the_call() -> None:
    gone, release = asyncio.Event(), asyncio.Event()
    started: list[str] = []

    def on_event(event: LimitfulEvent) -> None:
        if isinstance(event, JobStarted):
            started.append(event.task_name)

    async with RateController(1, max_queued=4, name="inventory") as inventory:
        with inventory.subscribe(on_event):
            async with inventory.slot():  # the only slot is taken, so the lookup queues
                request = request_that_disconnects(gone)
                call = asyncio.create_task(
                    unless_disconnected(request, inventory.run(lookup, release))
                )
                gone.set()
                with pytest.raises(ClientDisconnectedError):
                    await call
            release.set()
            await inventory.aclose()  # drain while still subscribed
    assert "lookup" not in started  # removed from the queue; it never ran


@pytest.mark.asyncio
async def test_disconnect_after_start_cancels_the_call() -> None:
    gone, release, running = asyncio.Event(), asyncio.Event(), asyncio.Event()
    outcomes: list[str] = []

    def on_event(event: LimitfulEvent) -> None:
        if isinstance(event, JobStarted):
            running.set()
        elif isinstance(event, JobFinished):
            outcomes.append(event.outcome)

    async with RateController(1, max_queued=4, name="inventory") as inventory:
        with inventory.subscribe(on_event):
            request = request_that_disconnects(gone)
            call = asyncio.create_task(unless_disconnected(request, inventory.run(lookup, release)))
            await running.wait()
            gone.set()
            try:
                with pytest.raises(ClientDisconnectedError):
                    await call
                await settle()
                assert inventory.snapshot().in_flight == 0  # stopped without being released
            finally:
                release.set()  # never leave the job blocked, even if the assertion fails
            await inventory.aclose()  # drain while still subscribed
    assert outcomes == ["cancelled"]
```

## Starlette and ASGI

A pure ASGI middleware that bounds concurrent requests to any ASGI app and sheds
excess load with `503` before the app runs. It uses `slot()`, so the slot also
covers a streamed response body. The slot is held until the app returns: a
client disconnect frees it only when the app stops on disconnect (see
[Client disconnects](#client-disconnects)).

The application's lifespan owns the controller, so shutdown drains admitted
requests and later requests are shed with `503` (`ControllerClosedError` is a
`RejectedError`). Build the app in a factory so each test gets a fresh
controller on its own loop.

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route
from starlette.types import ASGIApp, Receive, Scope, Send

from limitful import JobCancelledError, RateController, RejectedError, TimedOutError


class LoadShedding:
    def __init__(self, app: ASGIApp, *, controller: RateController, max_wait: float) -> None:
        self.app = app
        self.controller = controller
        self.max_wait = max_wait

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        admitted = False
        try:
            async with self.controller.slot(deadline=self.max_wait):
                admitted = True
                await self.app(scope, receive, send)
        except (JobCancelledError, RejectedError, TimedOutError):
            if admitted:
                raise  # raised by the app itself, not by admission
            busy = PlainTextResponse("server busy", status_code=503, headers={"Retry-After": "1"})
            await busy(scope, receive, send)


async def homepage(request: Request) -> JSONResponse:
    return JSONResponse({"hello": "world"})


def create_app() -> Starlette:
    requests = RateController(64, max_queued=128, name="http-requests")

    @asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncGenerator[None]:
        async with requests:  # shutdown drains admitted requests
            yield

    return Starlette(
        routes=[Route("/", homepage)],
        middleware=[Middleware(LoadShedding, controller=requests, max_wait=0.25)],
        lifespan=lifespan,
    )


app = create_app()
```

## redis-py

The application owns the `redis.asyncio.Redis` client; Limitful borrows it
through `RedisPyAdapter` and never closes it. In a FastAPI app, create both in
the lifespan:

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis.asyncio import Redis

from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    redis = Redis(host="redis.internal", port=6379)
    try:
        async with (
            RedisSynchronization(
                RedisPyAdapter(redis),
                key_prefix="shop:limitful",
                heartbeat_every=10.0,  # required: the portable default is not chosen
                stale_after=45.0,
            ) as sync,
            RateController(40, max_queued=1_000, synchronization=sync.scope("psp")) as psp,
        ):
            app.state.psp = psp
            yield
    finally:
        await redis.aclose()  # after Limitful has released its claims and membership


app = FastAPI(lifespan=lifespan)
```

See [redis-synchronization.md](./redis-synchronization.md) for accurate versus
loose providers, outages, and testing without Redis.

## stamina and tenacity

A function returned by `controller.wrap` is a plain async function, so both
libraries decorate it. Put the retry decorator **above** the wrap, as with
`limitful.retry`, so each attempt is re-admitted and the backoff holds no slot.

```python
import asyncio

import httpx
import stamina
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential_jitter

from limitful import QueueFullError, RateController


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://catalog.example.com") as http,
        RateController(10, max_queued=100) as catalog,
    ):

        @stamina.retry(on=(httpx.TransportError, QueueFullError), attempts=4, wait_initial=0.2)
        @catalog.wrap
        async def product(sku: str) -> str:
            response = await http.get(f"/products/{sku}")
            response.raise_for_status()
            return str(response.json()["title"])

        @retry(
            stop=stop_after_attempt(3),
            wait=wait_exponential_jitter(initial=0.2, max=5.0),
            retry=retry_if_exception_type(httpx.TransportError),
            reraise=True,
        )
        @catalog.wrap
        async def price(sku: str) -> float:
            response = await http.get(f"/prices/{sku}")
            response.raise_for_status()
            return float(response.json()["amount"])

        print(await product("SKU-1"), await price("SKU-1"))


asyncio.run(main())
```

| | `limitful.retry` | stamina | tenacity |
| --- | --- | --- | --- |
| `attempts` counts the first call | Yes | Yes (verified) | `stop_after_attempt(n)`: yes |
| Exhausted error | `RetryExhaustedError` with **every** attempt | Last exception | `RetryError` (last), or last with `reraise=True` |
| Retries `CancelledError` | Never | Never (`BaseException`) | Never by default |
| Test time | Injected `ManualClock` | Global `stamina.set_testing(...)` | `sleep=` injection |
| Classification shared with adaptive capacity | `classify=` | — | — |

Retrying `QueueFullError` after a backoff is reasonable for background work;
for a user-facing request, prefer to fail fast and answer `503`.
`limitful.retry` does not retry it unless `classify` opts it in
([retry-decorator.md](./retry-decorator.md#how-it-behaves)).

## anyio and Trio

FastAPI and Starlette run anyio on asyncio, and Limitful works there unchanged:
both sides use asyncio's `CancelledError`. Trio is not supported in v1; Limitful
raises a clear `RuntimeError` when no asyncio loop is running
([PY-014](./decisions.md#py-014-which-async-runtime-and-which-python-version)).
