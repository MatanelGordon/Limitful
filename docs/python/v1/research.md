# Research: how Python designs libraries like Limitful

This page condenses the research brief that fed the Python proposal. Every
claim the proposal relies on was re-checked on 2026-12-18 against an installed
wheel, a local Python run, or the project's own documentation. Claims that
could not be checked say so.

## Verification log

Run under CPython 3.11.15 (the floor) and 3.14.7 with these versions from PyPI:
pyright 1.1.414, mypy 2.5.0, ruff 0.17.8, httpx 0.29.0, aiohttp 3.14.5,
fastapi 0.168.3, starlette 1.11.1, redis 8.2.1, structlog 26.1.0,
opentelemetry-api 1.46.2, prometheus_client 0.27.0, stamina 26.2.0,
tenacity 9.2.1, anyio 4.16.0, looptime 0.10, time-machine 3.6.0.

| Claim | How it was checked | Result |
| --- | --- | --- |
| An `ExceptionGroup` subclass that also inherits a library base works with both `except LimitfulError` and `except* ConnectionError` | Local script on 3.11 | Holds. MRO is `RetryExhaustedError → ExceptionGroup → BaseExceptionGroup → LimitfulError → Exception` |
| asyncio primitives bind to the first loop that uses them; a module-level object fails under a second `asyncio.run` | Local script with a contended `Semaphore` | Holds: `RuntimeError: ... is bound to a different event loop` |
| `asyncio.create_task(coro, context=ctx)` keeps the caller's contextvars when a different task creates the job | Local script on 3.11 | Holds |
| Cancelling a caller awaiting `asyncio.shield(task)` leaves the task running, and its result can still be collected | Local script | Holds. This was the D-182 shape in stdlib terms; D-248 later changed what Python does on caller cancellation |
| ruff's `N` selection (enabled in `python/main/pyproject.toml`) reports N818 for `class QueueFull(Exception)` | `ruff check --select N` | Holds |
| stamina `attempts=3` performs three calls in total, including the first | Ran a failing function under `@stamina.retry(on=ValueError, attempts=3)` | Holds: 3 calls. stamina also logs through structlog when it is installed |
| tenacity `stop_after_attempt(3)` makes three calls and raises `RetryError` wrapping only the last attempt unless `reraise=True` | Local script | Holds |
| aiohttp client middleware type is `Callable[[ClientRequest, ClientHandlerType], Awaitable[ClientResponse]]`, passed as `ClientSession(middlewares=...)` | `aiohttp/client_middlewares.py`, `client.py` | Holds (3.12+) |
| httpx transports implement `AsyncBaseTransport.handle_async_request(request)` and return when headers arrive | `httpx/_transports/base.py` | Holds |
| time-machine does not move `time.monotonic()`, so it cannot drive asyncio timers | Comment in `time_machine/cli.py` | Holds |
| `asyncio.Queue.shutdown()` and `QueueShutDown` exist from 3.13, not 3.11 | `hasattr` on 3.11 and 3.14 | Holds |
| anyio `from_thread.start_blocking_portal(backend="asyncio")` exists | `inspect.signature` | Holds |
| redis-py asyncio clients close with `aclose()` | `redis/asyncio/client.py` | Holds |
| The proposed API (TypeVarTuple `run`, `Unpack[TypedDict]` job options, `ParamSpec` `wrap` and its decorator-factory overload, overloaded `__init__`) type-checks | A `.pyi` prototype checked with pyright strict and mypy strict on 3.11 | Holds. One limit: mypy cannot infer a lambda with default parameters against a `ParamSpec` callable, so examples pass named functions or simple lambdas |
| Starlette guidance favouring pure ASGI middleware over `BaseHTTPMiddleware` | Not re-verified | **Unverified.** The proposal uses pure ASGI middleware anyway, so nothing depends on it |
| The anyio 5.0 timeline | Not verifiable from a release | **Unverified.** Nothing depends on it |

## Reference libraries used

| Library | What Limitful takes from it | What it rejects |
| --- | --- | --- |
| `asyncio` (stdlib) | `async with`, `TaskGroup`, `timeout`, `to_thread`, `CancelledError` as a `BaseException`, `aclose()` | Unbounded `Semaphore` waiters and `Queue(maxsize=0)` defaults (INV-3) |
| anyio 4.16 | Callable-plus-arguments submission (`start_soon(func, *args, name=None)`), the blocking portal for sync callers | A required dependency in v1 ([PY-014](./decisions.md#py-014-which-async-runtime-and-which-python-version)) |
| aiolimiter, anyio `CapacityLimiter` | `async with limiter:` as the block-level shape (`slot()`) | No queue bound, no rejection, no stage timeouts |
| aiometer | `async with amap(...) as results: async for ...` lazy fan-out | Its completion-order default |
| stamina 26.2 | Decorator-first retry, `attempts` that counts the first call, `float \| timedelta` durations, exception-type filters | A process-global testing switch in place of an injected clock |
| tenacity 9.2 | Composable wait strategies as plain callables, `sleep` injection | Retry-forever default, `RetryError` wrapping only the last attempt |
| httpx 0.29 | Small frozen value objects beside keyword arguments, the transport seam, `aclose()` | Sync/async twin classes for a stateful scheduler |
| aiohttp 3.14 | Client middleware as an integration seam, "order matters" documentation | — |
| redis-py 8.2 | App-owned async client injected into an adapter | Owning the connection |
| aiodataloader / Strawberry `DataLoader` | `await loader.load(key)`; the batch function returns values or `Exception` instances in input order | Unbounded queues |
| python-trio `outcome` | `capture(...)` returning a value-or-error object with `unwrap()` | Its `Value`/`Error` class names |
| pyrate-limiter, limits | — | Mixed sync/async returns, `Callable[..., Any]` decorators, millisecond and second units side by side |
| pybreaker | — | Listener inheritance (Limitful bans base classes) |
| returns, `result` | — | A Result dependency: returns needs a mypy plugin; `result` is unmaintained |

## Idioms adopted

1. **Callable in, awaitable out.** Work is passed as a function plus arguments,
   never as a started coroutine, as in anyio `start_soon` and
   `loop.run_in_executor`.
2. **Keyword-only configuration with defaults**, the defining limit allowed
   positionally (`Semaphore(10)`, `CapacityLimiter(10)`), small frozen values for
   grouped knobs (`Wait(max_waiting=500)`, `TokenBucket(capacity=200)`).
3. **Decorators that preserve signatures** through `ParamSpec`, applied at a
   composition root rather than at import time.
4. **`async with` owns lifetimes**; `aclose()` is the explicit form.
5. **Exceptions for expected failures**, with an opt-in value form for `match`.
6. **`except*` for aggregated failures**, now familiar from `TaskGroup`.
7. **`typing.Protocol` for every injection seam**, frozen slotted dataclasses for
   options, events, and snapshots, `py.typed`.
8. **Float seconds or `timedelta`** for every duration, as in stamina.
9. **Registered callbacks for events**, returning an unsubscribe handle. The
   registration shape is familiar from httpx `event_hooks` and aiohttp
   `TraceConfig`, but those hooks are async and run inside the request; Limitful's
   listeners are synchronous and run on the loop right after a state commit, so
   they must stay fast (a slow sink goes behind `logging.handlers.QueueHandler`
   or a queue of your own).
10. **Extras plus import-guarded submodules** for optional integrations, as in
    `httpx[http2]` and `limits[redis]`.

## Idioms rejected

| Idiom | Why |
| --- | --- |
| Module-global controller plus import-time decorators as the taught path | Loop binding (verified above), hidden singletons, untestable |
| `@limit(concurrency=10)` decorator factory that owns a private limiter | Cannot share a budget or be closed; hidden state |
| Accepting coroutine objects (`run(fetch(url))`) | Not lazy, cannot be retried, warns "never awaited" when rejected |
| `asyncio.run()` inside library helpers | Breaks under a running loop and in notebooks |
| A sync twin generated with unasync | Doubles the test matrix for a stateful scheduler; see [PY-015](./decisions.md#py-015-what-does-sync-code-do-on-day-one) |
| Async-iterator event streams | Need a bounded buffer that drops or blocks; PEP 789 hazards |
| freezegun or time-machine for timers | Neither drives `loop.time()` safely |
| Configuring logging handlers | The library never logs on the user's behalf |

## Python facts the docs rely on

- `asyncio.CancelledError` is a `BaseException`; `except Exception` never catches
  it. Limitful never raises it for its own outcomes and never swallows it.
- `asyncio.timeout()` (3.11) turns only *its own* cancellation into
  `TimeoutError`, using `Task.cancelling()` and `uncancel()`.
- PEP 695 `def f[T]()` syntax needs 3.12, so examples use `TypeVar`.
- `Unpack`, `Self`, and `TypeVarTuple` are importable from `typing` on 3.11,
  so the core needs no `typing_extensions`. Using `Unpack[TypedDict]` for
  `**kwargs` is PEP 692, *specified* for 3.12; pyright and mypy accept it in
  code that targets 3.11, and at runtime it is only an annotation.
- `ExceptionGroup`, `except*`, `TaskGroup`, `asyncio.timeout`, `StrEnum`, and
  `Self` are all 3.11.

## Sources

- Research brief: `.runs/lang-docs-v1/research/python.md` (input; its claims were
  re-checked as listed above).
- Python: https://docs.python.org/3/library/asyncio-task.html ·
  https://docs.python.org/3/library/asyncio-queue.html ·
  https://peps.python.org/pep-0654/ · https://peps.python.org/pep-0612/ ·
  https://peps.python.org/pep-0646/ · https://peps.python.org/pep-0692/ ·
  https://peps.python.org/pep-0789/
- anyio: https://anyio.readthedocs.io/en/stable/threads.html
- stamina: https://stamina.hynek.me/en/stable/api.html
- tenacity: https://tenacity.readthedocs.io/en/latest/
- httpx transports: https://www.python-httpx.org/advanced/transports/
- aiohttp client middleware: https://docs.aiohttp.org/en/stable/client_advanced.html
- FastAPI lifespan: https://fastapi.tiangolo.com/advanced/events/
- redis-py asyncio: https://redis.readthedocs.io/en/stable/examples/asyncio_examples.html
- prometheus_client custom collectors: https://prometheus.github.io/client_python/collector/custom/
- OpenTelemetry Python API: https://opentelemetry-python.readthedocs.io/en/latest/api/metrics.html
- aiodataloader: https://github.com/syrusakbary/aiodataloader
- trio outcome: https://outcome.readthedocs.io/
- looptime: https://github.com/nolar/looptime
