# Retry: `limitful.retry` and `DeferredRetryQueue`

`limitful.retry(...)` builds a frozen `RetryPolicy` that re-runs an async
function on failure with an explicit attempt budget, a delay policy, and an
optional classifier. Use it as a decorator, a wrapper, or a one-shot runner. It
depends on no other Limitful utility; stack it **above** a controller's `wrap`
so every attempt re-enters admission and the backoff holds no slot
([PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose)).

## Quick start

```python
import asyncio

import httpx

import limitful


@limitful.retry(attempts=3, delay=0.2)
async def fetch_exchange_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"https://fx.example.com/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


async def main() -> None:
    async with httpx.AsyncClient() as http:
        print(await fetch_exchange_rate(http, "EUR"))


asyncio.run(main())
```

`attempts=3` means at most three executions in total: the first call plus two
retries (D-010). Every argument is optional: `limitful.retry()` makes 3
attempts with a fixed 0.1 s delay and no jitter ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)). With no `on=` or
`classify=`, every `Exception` the function raises is retried, except
Limitful's refusals, timeouts, and cancellations
([How it behaves](#how-it-behaves)).

## How it behaves

- `attempts` counts every execution, including the first. `attempts=1` turns
  retrying off: one execution and no delay. An eligible failure still raises
  `RetryExhaustedError`, holding that one exception, so the caller's `except`
  clauses do not change with the number of attempts. A failure that is not
  eligible is raised unchanged.
- A failure is retried when it matches `on` (default `Exception`) and
  `classify` (if given) returns a retryable class: `"throttled"`,
  `"overloaded"`, or `"transient-failure"`. `"caller-error"`, `"ignore"`, and
  `"success"` stop retrying. A failure that is not retried is raised
  unchanged.
- **The default** ([D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)): with no `on=` or `classify=`, retry repeats any
  `Exception` the function raises, `TypeError` included: there is no list of
  programmer errors. Three kinds are not retried by default, and a `classify`
  may opt them in by returning a retryable class:
  - `RejectedError`: queue full, waiting room full, deadline unreachable,
    already queued, and the other refusals (a full queue signals overload, and
    retrying adds to it);
  - `TimedOutError`, all three stages;
  - a nested `RetryExhaustedError`.

  Naming one of these in `on=` does not opt it in. A `classify` whose fallback
  is `"transient-failure"` does, so return another class for the ones you do
  not want.
- **Cancellation is terminal, and it is checked first** (INV-5, D-012). Before
  `on`, `classify`, `on_event`, or any backoff, the policy re-raises at once,
  with no further attempt:
  - your own `asyncio.CancelledError` (a `BaseException`, so `on` could never
    match it anyway);
  - `JobCancelledError`, Limitful cancelling the attempt, for example
    cancel-pending shutdown of the controller it was queued or running in;
  - `ControllerClosedError`, because a closed controller refuses every later
    attempt (INV-10), although it is a `RejectedError`;
  - `InvalidJobOptionsError`, which no later attempt can fix;
  - every `BaseException` that is not an `Exception`.

  Some of these are ordinary `Exception`s, which is why the rule is separate.
  No `on=` or `classify=` can override it.
- Backoff happens outside any controller the wrapped function uses, holding no
  slot (INV-6). Each attempt re-enters normal admission (D-015).
- When attempts run out, `RetryExhaustedError` (an `ExceptionGroup`) carries
  every attempt's exception (D-017). Retry labels exceptions with notes such as
  `attempt 2 of 3`; one exception object that is shared or cached carries only
  the latest retry's notes, beside your own.
- A first-attempt success incurs no delay and no hook.
- The function must be async (return an awaitable). A plain `def` function is
  called once and raises `TypeError`, with no retry and no hook, so its side
  effect is not repeated.
- **Each attempt runs in its own task** with a copy of the caller's context.
  Two things follow: context variables **set** inside the function do not reach
  the caller (or the next attempt), and `asyncio.current_task()` inside the
  function is the attempt's task. This keeps the caller's cancellation count
  honest: CPython 3.11 and 3.12 can leave a task marked as cancelled after a
  `TaskGroup` in it fails while exiting, which would otherwise look like the
  caller giving up.

Full contract: [RetryDecorator](../../utilities/retry-decorator.md).

## Recipes

### Exponential backoff with jitter for transient HTTP failures

Retry what a repeat can fix: network errors, a few statuses, and a job that
timed out **before it started**. `on` keeps everything else (a `KeyError` in
your parsing, a `TypeError`) out of the retry loop entirely; `classify` turns
permanent statuses into `"caller-error"`, which re-raises at once. A timeout
is not retried by default, so the classifier opts the two never-started stages
in. The execution stage stays out: the call may have reached the server, so
only a pure read or a call with an idempotency key may repeat it. An
`asyncio.timeout` around the call is the caller's budget for all attempts and
backoff together.

```python
import asyncio

import httpx

import limitful
from limitful import (
    OutcomeClass,
    RateController,
    RetryContext,
    TimedOutError,
    exponential_backoff,
)

RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


def http_outcome(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, TimedOutError):
        if error.stage == "execution":
            return "caller-error"  # it may have run: never repeat a write without a key
        return "transient-failure"  # pre-admission or queue-wait: it never started
    if isinstance(error, httpx.HTTPStatusError):
        if error.response.status_code in RETRYABLE_STATUSES:
            return "transient-failure"
        return "caller-error"  # 400, 404, 422, ...: the same request fails the same way
    return "transient-failure"  # an httpx.TransportError: `on` lets nothing else through


TRANSIENT = limitful.retry(
    attempts=5,
    backoff=exponential_backoff(base=0.1, maximum=5.0),  # 0.1, 0.2, 0.4, ... with full jitter
    on=(httpx.TransportError, httpx.HTTPStatusError, TimedOutError),
    classify=http_outcome,
)


async def get_order(http: httpx.AsyncClient, order_id: str) -> dict[str, object]:
    response = await http.get(f"https://orders.example.com/{order_id}")
    response.raise_for_status()
    order: dict[str, object] = response.json()
    return order


async def main() -> None:
    orders = RateController(8, max_queued=200, queue_wait_timeout=1.0, execution_timeout=5.0)
    async with httpx.AsyncClient() as http, orders:
        fetch = TRANSIENT(orders.wrap(get_order))
        async with asyncio.timeout(10.0):  # the caller's budget, backoff included
            print(await fetch(http, "ord-77"))


asyncio.run(main())
```

### Honor `Retry-After` and never retry caller errors

The classifier says what a failure *means* (D-140); the backoff reads the
server's hint. `Retry-After` is either a number of seconds or an HTTP date, and
a malformed value falls back to your own backoff. The hint is capped, and the
whole operation still runs under the caller's budget.

```python
import asyncio
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

import limitful
from limitful import OutcomeClass, RetryContext

MAX_DELAY = 30.0  # never wait longer than this between attempts, whatever the server says


def classify(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, httpx.TransportError):
        return "transient-failure"
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        if status == 429:
            return "throttled"
        if status in {502, 503, 504}:
            return "overloaded"
    return "caller-error"  # any other status: retrying the same request cannot help


def retry_after(response: httpx.Response) -> float | None:
    value = response.headers.get("Retry-After", "").strip()
    if value.isdigit():
        return float(value)  # delay-seconds
    try:
        when = parsedate_to_datetime(value)  # HTTP-date
    except (TypeError, ValueError):
        return None  # absent or malformed: use our own backoff
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - datetime.now(UTC)).total_seconds())


def backoff(context: RetryContext) -> float:
    error = context.error
    hint = retry_after(error.response) if isinstance(error, httpx.HTTPStatusError) else None
    if hint is not None:
        return min(MAX_DELAY, hint)
    return min(MAX_DELAY, 0.25 * 2 ** (context.attempt - 1)) * context.random.uniform(0.5, 1.0)


@limitful.retry(
    attempts=6,
    backoff=backoff,
    on=(httpx.TransportError, httpx.HTTPStatusError),
    classify=classify,
)
async def create_charge(http: httpx.AsyncClient, amount_cents: int, idempotency_key: str) -> str:
    response = await http.post(
        "https://psp.example.com/charges",
        json={"amount": amount_cents},
        headers={"Idempotency-Key": idempotency_key},  # a repeated attempt cannot charge twice
    )
    response.raise_for_status()
    return str(response.json()["id"])


async def main() -> None:
    async with httpx.AsyncClient() as http:
        async with asyncio.timeout(60.0):  # the caller's budget across attempts and backoff
            print(await create_charge(http, 4_200, "order-91"))


asyncio.run(main())
```

### Retry a whole batch

Decorating the batch function retries every item in the batch together, as one
call. Use it for an idempotent bulk call; give the accumulator no `controller=`
(a limit goes inside the policy, as in
[async-accumulator.md](./async-accumulator.md#composition)).

```python
import asyncio
from collections.abc import Sequence

import httpx

import limitful
from limitful import AsyncAccumulator


async def main() -> None:
    whole_batch = limitful.retry(attempts=3, delay=0.2, on=httpx.TransportError)
    async with httpx.AsyncClient(base_url="https://geo.example.com") as http:

        @whole_batch
        async def bulk_geocode(addresses: Sequence[str]) -> list[tuple[float, float] | Exception]:
            response = await http.post("/geocode", json={"addresses": list(addresses)})  # a lookup
            response.raise_for_status()
            return [(float(hit["lat"]), float(hit["lon"])) for hit in response.json()["results"]]

        async with AsyncAccumulator(
            bulk_geocode, max_batch_size=50, accumulation_interval=0.05, max_queued=5_000
        ) as geocoder:
            print(await geocoder.submit("Rua Augusta 1, Lisboa"))


asyncio.run(main())
```

### Retry one caller's item

Decorating `submit` retries one caller. Each attempt re-enters accumulation and
may land in a different batch. What an attempt fails with is what the batch
produced for that item: the item's own exception from the result list, or the
batch's exception when the whole call failed (D-045). Here only network
failures are retried; "address not found" is not.

```python
import asyncio
from collections.abc import Sequence

import httpx

import limitful
from limitful import AsyncAccumulator


async def main() -> None:
    per_item = limitful.retry(attempts=3, delay=0.2, on=httpx.TransportError)
    async with httpx.AsyncClient(base_url="https://geo.example.com") as http:

        async def bulk_geocode(addresses: Sequence[str]) -> list[tuple[float, float] | Exception]:
            response = await http.post("/geocode", json={"addresses": list(addresses)})
            response.raise_for_status()
            hits: dict[str, dict[str, float]] = response.json()["results"]
            return [
                (hits[a]["lat"], hits[a]["lon"]) if a in hits else LookupError(a) for a in addresses
            ]

        async with AsyncAccumulator(
            bulk_geocode, max_batch_size=50, accumulation_interval=0.05, max_queued=5_000
        ) as geocoder:
            geocode = per_item(geocoder.submit)
            print(await geocode("Praça do Comércio, Lisboa"))


asyncio.run(main())
```

Pick one of the two. Stacked, the outer policy adds nothing: an exhausted inner
policy raises `RetryExhaustedError`, which is not retried unless a `classify`
opts it in, and then attempts multiply (3 × 3 calls).

### Reuse one policy across functions, with variants

```python
import asyncio
import dataclasses

import httpx

import limitful

DEFAULT = limitful.retry(attempts=4, delay=0.5, on=httpx.TransportError)
FAST_FAIL = dataclasses.replace(DEFAULT, attempts=2)  # frozen: derive, never mutate
# Changing from a delay you chose to a backoff names both (the 0.1 s default
# delay needs no `delay=None`).
PATIENT = dataclasses.replace(
    DEFAULT, delay=None, backoff=limitful.exponential_backoff(base=0.5, maximum=10.0)
)


async def ping(http: httpx.AsyncClient, url: str) -> int:
    return (await http.get(url)).status_code


async def main() -> None:
    async with httpx.AsyncClient() as http:
        print(await DEFAULT.run(ping, http, "https://status.example.com/a"))
        print(await FAST_FAIL.run(ping, http, "https://status.example.com/b"))


asyncio.run(main())
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `attempts` | `int` | `3` ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)) | Total executions, including the first |
| `delay` | `float \| timedelta` | `0.1` s, fixed, no jitter (D-249); not used with `backoff=` | Fixed delay between attempts |
| `backoff` | `Callable[[RetryContext], float \| timedelta] \| None` | `None` (the fixed delay) | Context-aware delay: attempt, error, elapsed, seeded `random` |
| `on` | exception type or tuple | `Exception` | Which failures are eligible at all. It never makes a cancellation eligible |
| `classify` | `Callable[[Exception, RetryContext], OutcomeClass] \| None` | `None`: the [default](#how-it-behaves) ([D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)) | D-141 vocabulary; `"caller-error"`, `"ignore"`, `"success"` stop |
| `on_event` | `Callable[[RetryEvent], object] \| None` | `None` | Receives `AttemptFailed` after each failed attempt (not for the always-terminal errors) and, from a `DeferredRetryQueue`, each job's `RetryFinished` |
| `random` | `random.Random \| None` | a private `Random()` | Seed it in tests |
| `clock` | `Clock \| None` | loop clock | Drives the delays |
| Retry scheduling priority (D-016) | — | `Undecided`; not attachable in v1 ([PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose)) | — |

`retry(...)` validates at construction: passing both `delay=` and `backoff=`
raises `ValueError`, and the type checker rejects it before that. The default
delay is simple on purpose: clients that fail together retry together, so
exponential backoff, jitter, and `Retry-After` handling are explicit opt-ins
([owner decisions](./decisions.md#owner-decisions)).

`exponential_backoff(*, base, maximum, multiplier=2.0, jitter=True)` returns a
`backoff` callable: `base * multiplier ** (attempt - 1)`, capped at `maximum`,
with full jitter drawn from the context's `random`.

## Errors and outcomes

```python
import asyncio

import httpx

import limitful
from limitful import RetryExhaustedError


@limitful.retry(attempts=3, delay=0.1, on=(httpx.ConnectError, httpx.ReadTimeout))
async def fetch_feed(http: httpx.AsyncClient) -> bytes:
    response = await http.get("https://feeds.example.com/prices.xml")
    response.raise_for_status()
    return response.content


async def main() -> None:
    async with httpx.AsyncClient() as http:
        try:
            print(len(await fetch_feed(http)))
        except RetryExhaustedError as exc:  # every attempt failed with an eligible error
            print(f"{exc.attempts} attempts failed; last: {exc.last!r}")
            for attempt in exc.exceptions:
                print(" -", repr(attempt), attempt.__notes__)
        except httpx.HTTPStatusError as exc:  # not eligible under `on`: raised unchanged, no retry
            print("feed returned", exc.response.status_code)


asyncio.run(main())
```

`except*` matches inside the group, for example `except* httpx.ConnectError`.
`except* RetryExhaustedError` is not allowed (Python forbids `except*` with an
`ExceptionGroup` type); use plain `except RetryExhaustedError` for the group
itself. Inside `capture()`, exhaustion arrives as `Err(error=RetryExhaustedError(...))`.

## Cancellation and deadlines

```python
import asyncio

import limitful


@limitful.retry(attempts=10, delay=5.0)
async def flaky() -> None:
    raise ConnectionError("downstream reset the connection")


async def main() -> None:
    try:
        async with asyncio.timeout(1.0):  # cancels during the first 5 s backoff
            await flaky()
    except TimeoutError:
        print("stopped during backoff; no further attempts")


asyncio.run(main())
```

- Cancelling the caller during backoff ends retrying immediately; no attempt
  starts afterwards.
- Cancelling the caller during an attempt cancels the attempt's task and waits
  until it has ended. The caller then gets `CancelledError`, also when the
  function swallowed the cancellation and returned or raised something else.
- When the event loop shuts down (`asyncio.run` cancelling everything), an
  attempt can be cancelled twice, by the loop and again by its cancelled
  caller. Cleanup inside a retried function must tolerate a second
  cancellation, as under a `TaskGroup`.
- Cancelling while an attempt runs inside a controller follows that
  controller's rule: the caller is cancelled at once and the attempt's job
  task is cancelled ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)). The policy never retries it.
- An attempt that Limitful cancels (`JobCancelledError`, for example the
  controller's cancel-pending shutdown) or refuses because the controller is
  closed (`ControllerClosedError`) ends the retry at once with that error, not
  with `RetryExhaustedError` ([How it behaves](#how-it-behaves)).
- A `deadline=` or stage timeout belongs to each attempt. Neither a
  `TimedOutError` nor a `RejectedError` is retried by default (D-250). To
  retry a job that never started, opt it in with `classify`, as
  [the backoff recipe](#exponential-backoff-with-jitter-for-transient-http-failures)
  does. An execution-stage timeout means the call may already have happened:
  opt it in only for a pure read or a call with an idempotency key.
- The caller's deadline that D-250 makes terminal is your own
  `asyncio.timeout`, which arrives as `CancelledError`. `deadline=` is a start
  limit for one attempt and raises `TimedOutError` or
  `DeadlineUnreachableError`.

## Composition

Retry **above** the controller's `wrap`: every attempt is its own job, and the
backoff between attempts holds no slot. Retry calls that are safe to repeat: a
read, or a write carrying an idempotency key.

Composition order is your decision, as in every binding
([architecture: retry inside the limiter](../../architecture.md#retry-inside-the-limiter--rarely-what-you-want)).
The inverse order, `controller.wrap(policy(fn))`, is accepted and is usually
wrong: the controller sees one job, so one slot is held across every attempt
**and** every backoff sleep while the queue behind it starves. INV-6's
guarantee (no slot while waiting between attempts) covers retry applied
outside the controller; inside, the controller cannot see the attempts. Use it
only when one slot must stand for the whole logical operation, as in the
second example below. A start-rate limit does not see the later attempts in
this order. No binding refuses it, warns about it, or asks for an opt-in
([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding),
[PY-027](./decisions.md#py-027-should-a-controller-refuse-a-retrying-function)).

```python
import asyncio

import httpx

import limitful
from limitful import RateController


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://inventory.example.com") as http,
        RateController(10, max_queued=100) as inventory,
    ):

        async def stock_level(sku: str) -> int:
            response = await http.get(f"/stock/{sku}")  # a read: safe to repeat
            response.raise_for_status()
            return int(response.json()["available"])

        policy = limitful.retry(attempts=3, delay=0.5, on=httpx.TransportError)
        stock = policy(inventory.wrap(stock_level))  # each attempt takes its own slot
        print(await stock("SKU-1"))


asyncio.run(main())
```

The usually-wrong order, on purpose. A network switch accepts one
configuration change at a time, and a failed change must be retried before
any other change reaches the device. The single slot is the device's change
window, so it is held across the backoff, and the queue waits by design:

```python
import asyncio

import httpx

import limitful
from limitful import RateController


async def main() -> None:
    device = RateController(1, max_queued=20, name="switch-12-config")
    async with httpx.AsyncClient(base_url="https://switch-12.example.net") as http, device:

        async def apply_config(revision: str) -> None:
            response = await http.put("/config", json={"revision": revision})
            response.raise_for_status()

        # Retry INSIDE the controller: no other change can interleave between
        # a failed attempt and its retry, because the one slot is never released.
        policy = limitful.retry(attempts=3, delay=2.0, on=httpx.TransportError)
        apply = device.wrap(policy(apply_config))
        await apply("r-481")


asyncio.run(main())
```

| Order | What happens | Use |
| --- | --- | --- |
| `retry(wrap(fn))` / `@retry` above `@controller.wrap` | A failed attempt releases its slot, waits holding nothing, re-enters admission | Almost always, for retried work |
| `wrap(retry(fn))` / `@controller.wrap` above `@retry` | One job holds one slot across every attempt **and** every backoff sleep; the queue starves, and a start-rate limit counts one start | **Usually wrong.** Only when one slot must stand for the whole logical operation, as above |

stamina and tenacity decorate a wrapped function just as well; see
[integrations.md](./integrations.md#stamina-and-tenacity).

## Observability

```python
import asyncio

import limitful
from limitful import AttemptFailed, RetryEvent


def log_attempt(event: RetryEvent) -> None:
    if isinstance(event, AttemptFailed):
        print(
            f"attempt {event.attempt} failed ({event.classified_as}): {event.error!r}; next delay: {event.next_delay}"
        )


@limitful.retry(attempts=3, delay=0.01, on_event=log_attempt)
async def sync_ledger(account: str) -> None:
    await asyncio.sleep(0)


asyncio.run(sync_ledger("acc-1"))
```

`AttemptFailed` carries `attempt`, `error`, `classified_as`, and `next_delay`,
which is `None` when no further attempt follows. `classified_as` is `"ignore"`
for a failure that `on=` does not match or that the default leaves alone (a
refusal, a timeout, a nested exhaustion), and `"transient-failure"` for one the
default retries. For awaited calls, the `source` of the events and of
`RetryExhaustedError` is `"retry"`; in a `DeferredRetryQueue` it is the queue's
name.
A retry policy is a value, not a resource, so it has no snapshot; a
`DeferredRetryQueue` has one (below).

## Testing

```python
import asyncio
import random

import pytest

import limitful
from limitful import (
    JobCancelledError,
    OutcomeClass,
    RateController,
    RetryContext,
    RetryEvent,
    RetryExhaustedError,
)
from limitful.testing import ManualClock, settle


async def test_attempts_include_the_first_call_and_backoff_uses_the_clock() -> None:
    clock = ManualClock()
    calls: list[float] = []

    @limitful.retry(attempts=3, delay=10.0, clock=clock, random=random.Random(7))
    async def always_fails() -> None:
        calls.append(clock.now())
        raise ConnectionError("refused")

    task = asyncio.create_task(always_fails())
    await settle()
    assert calls == [0.0]
    await clock.advance(9.999)
    assert calls == [0.0]  # not before the delay
    await clock.advance(0.001)
    await clock.advance(10.0)
    with pytest.raises(RetryExhaustedError) as info:
        await task
    assert calls == [0.0, 10.0, 20.0]
    assert info.value.attempts == 3 and len(info.value.exceptions) == 3


async def test_caller_cancellation_is_never_retried() -> None:
    clock = ManualClock()
    calls = 0
    never_released = asyncio.Event()

    @limitful.retry(attempts=5, delay=1.0, clock=clock)
    async def slow_export() -> None:
        nonlocal calls
        calls += 1
        await never_released.wait()  # the attempt is still running when the caller cancels

    task = asyncio.create_task(slow_export())
    await settle()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await clock.advance(10.0)  # no backoff timer is pending, so nothing else runs
    assert calls == 1


async def test_cancel_pending_shutdown_is_never_retried() -> None:
    clock = ManualClock()
    classified: list[Exception] = []
    hooks: list[RetryEvent] = []
    submissions = 0
    release = asyncio.Event()

    def always_transient(error: Exception, context: RetryContext) -> OutcomeClass:
        classified.append(error)
        return "transient-failure"

    async def hold_the_slot() -> None:
        await release.wait()

    async def export_report(report_id: str) -> str:
        return f"exported {report_id}"

    # The period lets the running blocker finish; the queued export fails at once.
    exports = RateController(1, max_queued=10, clock=clock, graceful_shutdown_period=30.0)
    broad = limitful.retry(
        attempts=5,
        delay=1.0,
        on=Exception,
        classify=always_transient,
        on_event=hooks.append,
        clock=clock,
    )

    @broad
    async def export_with_retry(report_id: str) -> str:
        nonlocal submissions
        submissions += 1
        return await exports.run(export_report, report_id)

    blocker = asyncio.create_task(exports.run(hold_the_slot))
    queued = asyncio.create_task(export_with_retry("q3"))
    await settle()  # the blocker holds the only slot; the export is queued behind it
    closing = asyncio.create_task(exports.aclose(mode="cancel-pending"))
    try:
        with pytest.raises(JobCancelledError) as info:
            await queued
    finally:
        release.set()  # never leave the blocker running behind a failed assertion
        await closing
        await blocker
    assert info.value.stage == "queued"
    assert submissions == 1  # exactly one attempt
    assert classified == [] and hooks == []  # neither `classify` nor `on_event` saw it
```

## Deferred retries

`DeferredRetryQueue` is the fire-and-forget path (D-014): `submit` returns as
soon as the job is accepted, failed attempts wait in a bounded delayed queue,
and the ultimate success or failure is reported through **exactly one**
`RetryFinished` event per job, never silence
([PY-011](./decisions.md#py-011-how-is-the-deferred-retry-path-exposed)).
Storing what failed for good is your job: the queue is in memory (INV-14).

```python
import asyncio
import json
from dataclasses import dataclass
from pathlib import Path

import httpx

import limitful
from limitful import (
    DeferredRetryQueue,
    Err,
    LimitfulEvent,
    QueueFullError,
    RateController,
    RetryFinished,
    exponential_backoff,
)


@dataclass(frozen=True, slots=True)
class Webhook:
    url: str
    body: bytes
    delivery_id: str  # sent as the Idempotency-Key, so a repeated attempt is harmless


def append_dead_letters(hooks: list[Webhook]) -> None:
    with Path("dead-letters.jsonl").open("a", encoding="utf-8") as file:
        for hook in hooks:
            record = {"url": hook.url, "delivery_id": hook.delivery_id, "body": hook.body.decode()}
            file.write(json.dumps(record) + "\n")


async def main() -> None:
    policy = limitful.retry(
        attempts=8,
        backoff=exponential_backoff(base=1.0, maximum=300.0),
        on=httpx.HTTPError,
    )
    pending: dict[str, Webhook] = {}
    dead_letters: list[Webhook] = []

    def settle_delivery(event: LimitfulEvent) -> None:
        match event:
            case RetryFinished(job_id=job_id, outcome=Err(error=error)):
                print(f"{job_id} failed for good: {error!r}")
                dead_letters.append(pending.pop(job_id))
            case RetryFinished(job_id=job_id):
                del pending[job_id]
            case _:
                pass

    async with (
        httpx.AsyncClient() as http,
        # Room for every delivery the retry queue can hold, so none is refused here.
        RateController(8, max_queued=10_000, name="hooks-api") as hooks_api,
    ):

        async def deliver(hook: Webhook) -> None:
            response = await http.post(
                hook.url,
                content=hook.body,
                headers={"Content-Type": "application/json", "Idempotency-Key": hook.delivery_id},
            )
            response.raise_for_status()

        async with DeferredRetryQueue(
            hooks_api.wrap(deliver),  # every attempt is a job under the hooks API limit
            policy=policy,
            max_queued=10_000,
            name="webhooks",
        ) as webhooks:
            with webhooks.subscribe(settle_delivery):  # subscribed until the queue has drained
                try:
                    hook = Webhook("https://hooks.example.com/orders", b'{"order": 91}', "dlv-91")
                    try:
                        pending[await webhooks.submit(hook)] = hook
                    except QueueFullError:  # 10,000 deliveries are already pending
                        dead_letters.append(hook)
                finally:
                    await webhooks.aclose()  # drain while subscribed and while the client is open
    if dead_letters:
        await asyncio.to_thread(append_dead_letters, dead_letters)


asyncio.run(main())
```

- `submit` returns the job id before any attempt can finish, so recording the
  id right after `submit` never misses its `RetryFinished`.
- Close the queue **inside** the subscription and inside the HTTP client's
  lifetime. Leaving `with webhooks.subscribe(...)` first would drop the very
  events that drain produces. The outer `async with` then closes it again,
  which is a no-op.
- `aclose()` (and leaving `async with`) drains: pending and delayed retries
  still run. `aclose(mode="cancel-pending")` ends each job that is waiting out a
  delay, or has not started, with
  `RetryFinished(outcome=Err(JobCancelledError(...)))`. An attempt already
  running finishes and is not cancelled: its job reports success, or its own
  failure if no retry would have followed, and `JobCancelledError` otherwise.
- Cancellation is terminal here too: an attempt that fails with
  `JobCancelledError`, `ControllerClosedError`, or `InvalidJobOptionsError` ends
  its job at once.
- The queue has no `graceful_shutdown_period`: its shutdown is as above.
- Give a controller inside `fn` room for the queue's jobs. A `QueueFullError`
  from it is a refusal, which is not retried unless a `classify` opts it in, so
  the job would fail for good.
- A job runs with a copy of the submitter's context, but outside any current
  job: `current_job()` does not report the job that queued it.
- A broken `classify` or `backoff` ends the job with
  `Err(TaskFailedError(cause=...))` and is also reported to the loop's
  exception handler. So is a `fn` that returns no awaitable.
- Do not await `aclose()` from inside a job of the same queue: the queue waits
  for its jobs, so that call waits for itself. This is a caller error and is
  not detected.

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `fn` (positional) | `Callable[[*Ts], Awaitable[object]]` | **required** | One attempt; `submit(*args)` takes its arguments |
| `policy` | `RetryPolicy` | **required** | `attempts`, delays, `on`, `classify`, as for awaited retries |
| `max_queued` | `int` | `1024` ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)); every queue is bounded (INV-3) | Jobs accepted and not finished; beyond it `submit` raises `QueueFullError` |
| `name` | `str \| None` | generated | Labels events |
| `clock` | `Clock \| None` | the policy's clock, else the loop clock | Drives the delays |
| Overflow | — | `Reject` only | Other overflow policies are an [open item](../../utilities/retry-decorator.md#open-items) |

`snapshot()` returns `pending` (accepted, not finished), `delayed` (waiting out
a delay), `max_queued`, and `totals`. Where a delayed queue ends and terminal
dead-letter storage begins is an
[open item](../../utilities/retry-decorator.md#open-items); until it is decided,
`RetryFinished` with `Err` is the hand-off point.

A deterministic test of both terminal paths:

```python
import limitful
from limitful import DeferredRetryQueue, Err, JobCancelledError, RetryExhaustedError, RetryFinished
from limitful.testing import EventRecorder, ManualClock, settle


async def test_a_delayed_failure_is_reported_exactly_once() -> None:
    clock = ManualClock()
    recorder = EventRecorder()
    attempted_at: list[float] = []

    async def deliver(url: str) -> None:
        attempted_at.append(clock.now())
        raise ConnectionError(f"{url} refused the connection")

    policy = limitful.retry(attempts=3, delay=10.0, clock=clock)
    async with DeferredRetryQueue(deliver, policy=policy, max_queued=10, clock=clock) as webhooks:
        with webhooks.subscribe(recorder):
            job_id = await webhooks.submit("https://hooks.example.com/orders")
            await settle()
            assert webhooks.snapshot().delayed == 1  # attempt 1 failed; waiting out its delay
            await clock.advance(10.0)
            await clock.advance(10.0)
            await webhooks.aclose()  # drain while still subscribed
    [finished] = recorder.of_type(RetryFinished)  # exactly one terminal event
    assert finished.job_id == job_id and finished.attempts == 3
    assert isinstance(finished.outcome, Err)
    assert isinstance(finished.outcome.error, RetryExhaustedError)
    assert attempted_at == [0.0, 10.0, 20.0]


async def test_cancel_pending_reports_every_delayed_job() -> None:
    clock = ManualClock()
    recorder = EventRecorder()

    async def deliver(url: str) -> None:
        raise ConnectionError(f"{url} refused the connection")

    policy = limitful.retry(attempts=5, delay=60.0, clock=clock)
    webhooks = DeferredRetryQueue(deliver, policy=policy, max_queued=10, clock=clock)
    with webhooks.subscribe(recorder):
        await webhooks.submit("https://hooks.example.com/a")
        await webhooks.submit("https://hooks.example.com/b")
        await settle()  # both first attempts failed; both wait out a 60 s delay
        await webhooks.aclose(mode="cancel-pending")
    outcomes = [event.outcome for event in recorder.of_type(RetryFinished)]
    assert len(outcomes) == 2
    assert all(isinstance(o, Err) and isinstance(o.error, JobCancelledError) for o in outcomes)
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Entry point | `withRetry(fn, options)` | `RetryDecorator` | `@limitful.retry(...)` → `RetryPolicy`; `policy(fn)`, `policy.run(fn, *args)` | [PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose) |
| Eligibility | `classify` | predicate | `on=` exception types plus `classify` | [PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose) |
| Aggregate | `RetryExhaustedError { errors }` | aggregate exception | `RetryExhaustedError`, an `ExceptionGroup` | [PY-009](./decisions.md#py-009-how-are-exhausted-attempts-aggregated) |
| Retry priority | `retryPriority` | modes | `Undecided` in v1 | [PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose) |
| Deferred | `createDeferredRetryQueue` | resource | `DeferredRetryQueue` | [PY-011](./decisions.md#py-011-how-is-the-deferred-retry-path-exposed) |
| Cancellation | Checked before `classify` | Token | Checked before `on` and `classify`: `asyncio.CancelledError`, `JobCancelledError`, `ControllerClosedError`, and `InvalidJobOptionsError` are never retried | [PY-010](./decisions.md#py-010-what-is-the-retry-surface-and-how-does-it-compose), [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
