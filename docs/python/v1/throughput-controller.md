# ThroughputController

`ThroughputController` limits how much work may **start** per period: 100 calls
per second, 10,000 tokens per minute. It does not limit how many started calls
are still running; compose it with a [RateController](./rate-controller.md) when
you need both. The shared surface is in [controller.md](./controller.md).

## Quick start

```python
import asyncio

import httpx

from limitful import SlidingWindow, ThroughputController


async def send_sms(http: httpx.AsyncClient, phone: str, text: str) -> None:
    response = await http.post("https://sms.example.com/messages", json={"to": phone, "text": text})
    response.raise_for_status()


async def main() -> None:
    async with (
        httpx.AsyncClient() as http,
        ThroughputController(10, 1.0, strategy=SlidingWindow(), max_queued=1_000) as sms,
    ):
        phones = [f"+3519100000{n:02d}" for n in range(40)]
        await asyncio.gather(
            *(sms.run(send_sms, http, phone, "Your order shipped") for phone in phones)
        )


asyncio.run(main())
```

At most 10 messages start in any one-second window. The strategy is explicit:
there is no hidden default ([D-178](../../decisions.md#d-178-throughputcontroller-ships-caller-selected-throughput-strategies)).

## How it behaves

- `limit` credits are available per `per` seconds under the chosen strategy:
  `FixedWindow()`, `SlidingWindow()`, or `TokenBucket(capacity=...)`. The
  [ThroughputController spec](../../utilities/throughput-controller.md#throughput-strategies)
  says what each must guarantee; [how each one counts](#how-each-strategy-counts)
  is below.
- Each start spends `cost` credits (default `1`) once, at launch, and they are
  never refunded, even if the job fails ([D-165](../../decisions.md#d-165-throughputcontroller-spends-time-credits-atomically-at-launch)).
- Queue order is preserved: a costly job at the head waits for credits rather
  than letting cheaper jobs pass it.
- Work may start late (a busy loop) but never early, and missed time is never
  repaid as a burst.
- One timer per controller, armed for the next known eligibility; no polling.
- `estimated_start_at()` is computable here and returns `basis="computed"`.

## How each strategy counts

- **Fixed window.** Windows of `per` seconds follow one another from the moment
  the controller is activated, not from the first start. Two bursts can meet at
  a boundary: `limit` credits just before it and `limit` just after.
- **Sliding window.** An exact log of the starts still inside the window, so no
  stretch of `per` seconds holds more than `limit` credits. When `update`
  changes `per`, a start already made never leaves the log earlier than it would
  have, and new starts use the new period. A longer period cannot recall starts
  that had already left the shorter one.
- **Token bucket.** The bucket starts full, or with `initial_tokens`, and
  refills steadily at `limit` per `per`. `capacity` is separate from `limit`, so
  a full bucket can start `capacity + limit` credits in the first period.
- **Boundaries.** A boundary at most 1 ns ahead counts as arrived.
- **Quota subtraction.** Subtracting more than the balance clamps it at zero,
  and the returned balance shows it.
- **Reset quota.** A job whose `cost` is above `ResetQuota.credits` is refused
  at submission, even if a manual addition would have made room for it, because
  no reset brings that many.
- **Changing strategy.** The new strategy starts charged with what was just
  spent, so a switch is never a fresh allowance.
- **Start estimates.** An estimate follows every limit at once and assumes that
  nothing queued ahead is cancelled and that no limit changes. There is none
  (`None`) when only your own change could let the job start: a `ManualQuota`
  too low for it and the jobs ahead. A `deadline=` is then not refused at
  submission; it expires in the queue.

## Recipes

### Respect an LLM tokens-per-minute budget with `cost`

Credits are spent once, at launch, and never refunded, so `cost` must never be
lower than what the vendor will count. A guess such as `len(text) // 4` can be
low; the UTF-8 byte length is a safe upper bound for byte-level BPE tokenizers
(no token is shorter than one byte). Use the vendor's tokenizer when you want a
tighter count. Vendors usually count the requested output tokens too.

```python
import asyncio

import httpx

from limitful import ThroughputController, TokenBucket

MAX_OUTPUT_TOKENS = 512
FRAMING_TOKENS = 16  # per-request message framing, from the vendor's documentation
BURST_TOKENS = 20_000  # the bucket's capacity: no single request can cost more


def token_budget(prompt: str) -> int:
    """An upper bound, not an estimate: never lower than the vendor's count."""
    return len(prompt.encode("utf-8")) + FRAMING_TOKENS + MAX_OUTPUT_TOKENS


async def complete(http: httpx.AsyncClient, prompt: str) -> str:
    response = await http.post(
        "https://llm.example.com/v1/complete",
        json={"prompt": prompt, "max_tokens": MAX_OUTPUT_TOKENS},
    )
    response.raise_for_status()
    return str(response.json()["text"])


async def answer(tokens: ThroughputController, http: httpx.AsyncClient, prompt: str) -> str:
    cost = token_budget(prompt)
    if cost > BURST_TOKENS:  # would fail at submission with InvalidJobOptionsError
        raise ValueError(f"prompt needs up to {cost} tokens; split it below {BURST_TOKENS}")
    return await tokens.run(complete, http, prompt, cost=cost)


async def main() -> None:
    tokens = ThroughputController(
        90_000, 60.0, strategy=TokenBucket(capacity=BURST_TOKENS), max_queued=2_000, name="llm-tpm"
    )
    async with httpx.AsyncClient(timeout=None) as http, tokens:
        prompts = ["Summarise ticket 812", "Translate the release notes to French"]
        answers = await asyncio.gather(*(answer(tokens, http, prompt) for prompt in prompts))
        print(answers)


asyncio.run(main())
```

### Smooth a burst for a fragile downstream

`smooth=True` spreads starts evenly across the period instead of letting a
whole window's allowance start at once; `minimum_start_spacing` adds a floor
between any two starts.

```python
import asyncio

import httpx

from limitful import FixedWindow, ThroughputController


async def push_price(http: httpx.AsyncClient, sku: str, cents: int) -> None:
    (
        await http.put(f"https://legacy-erp.example.com/prices/{sku}", json={"cents": cents})
    ).raise_for_status()


async def main() -> None:
    erp = ThroughputController(
        300, 60.0, strategy=FixedWindow(), max_queued=5_000, smooth=True, minimum_start_spacing=0.1
    )
    async with httpx.AsyncClient() as http, erp:
        prices = {f"SKU-{n}": 999 + n for n in range(25)}
        await asyncio.gather(
            *(erp.run(push_price, http, sku, cents) for sku, cents in prices.items())
        )


asyncio.run(main())
```

### A daily quota on top of the pace

A partner allows 50 requests per second **and** 100,000 per calendar day (UTC).
The pace and the quota are separate gates with separate balances, and the
stricter one wins for every start: `snapshot().available_credits` is what the
pace allows in the current window; `snapshot().quota.balance` is what is left
of the stored allowance.

`ResetQuota(every=86_400.0)` would reset every 24 hours counted from the
controller's activation on its monotonic `clock` (the spec's local anchor), not
at the vendor's midnight; wall-clock-aligned boundaries are `Undecided`
([open item 12](../../utilities/throughput-controller.md#quota-and-updates)).
For a calendar-day quota, use a `ManualQuota` and top it up at the vendor's
boundary yourself:

```python
import asyncio
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

import httpx

from limitful import ManualQuota, SlidingWindow, ThroughputController

DAILY_ALLOWANCE = 100_000


def seconds_until_utc_midnight(now: datetime) -> float:
    midnight = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return (midnight - now).total_seconds()


def utc_now() -> datetime:
    return datetime.now(UTC)


async def refill_at_vendor_midnight(
    partner: ThroughputController, now: Callable[[], datetime] = utc_now
) -> None:
    # Wall-clock by design: this follows the vendor's calendar, not Limitful's clock.
    while True:
        await asyncio.sleep(seconds_until_utc_midnight(now()))
        quota = partner.snapshot().quota
        if quota is not None:  # top up to a full day; additions are capped at capacity
            await partner.adjust_quota(DAILY_ALLOWANCE - quota.balance)


async def enrich(http: httpx.AsyncClient, domain: str) -> dict[str, object]:
    response = await http.get("https://enrich.example.com/company", params={"domain": domain})
    response.raise_for_status()
    company: dict[str, object] = response.json()
    return company


async def main() -> None:
    partner = ThroughputController(
        50,
        1.0,
        strategy=SlidingWindow(),
        max_queued=10_000,
        # Start from the vendor's own remaining count if it reports one.
        quota=ManualQuota(capacity=DAILY_ALLOWANCE, initial_credits=DAILY_ALLOWANCE),
    )
    async with httpx.AsyncClient() as http, partner, asyncio.TaskGroup() as background:
        refill = background.create_task(refill_at_vendor_midnight(partner))
        try:
            print(await partner.run(enrich, http, "example.org"))
            snapshot = partner.snapshot()
            today = snapshot.quota.balance if snapshot.quota else None
            print("this second:", snapshot.available_credits, "today:", today)
        finally:
            refill.cancel()


asyncio.run(main())
```

- `await adjust_quota(delta)` adds `delta` credits atomically (capped at
  `capacity`), wakes the scheduler, and returns the new balance. A subtraction
  larger than the balance clamps at zero (the portable spec leaves this to each
  binding,
  [open item 13](../../utilities/throughput-controller.md#quota-and-updates));
  a controller without `quota=` raises `ValueError`.
- A job whose `cost` exceeds the quota's `capacity` (for `ResetQuota`, its
  `credits`) fails at submission with `InvalidJobOptionsError`.
- `refill_at_vendor_midnight` sleeps on the event loop on purpose: the vendor's
  midnight is calendar time, which no `Clock` models. Test it with looptime
  (which fakes the loop's time) and a fixed `now=`, as in
  [testing.md](./testing.md#code-that-also-sleeps-on-its-own); test the
  controller's own quota with `ManualClock`.
- See [Testing](#testing) for a reset boundary checked with `ManualClock`.

### Tell clients when to come back

Because eligibility is computable, a handler can answer `429` with an honest
`Retry-After`.

The estimate is advisory and reserves nothing, so the submission can still be
rejected or time out; map those outcomes as well.

```python
import asyncio
import math

from limitful import RejectedError, SlidingWindow, ThroughputController, TimedOutError


async def search(query: str) -> list[str]:
    await asyncio.sleep(0)
    return [query]


def come_back_later(api: ThroughputController) -> tuple[int, dict[str, str]]:
    estimate = api.estimated_start_at()
    seconds = math.ceil(estimate.starts_in) if estimate is not None else 1
    return 429, {"Retry-After": str(max(1, seconds))}


async def search_endpoint(api: ThroughputController, query: str) -> tuple[int, dict[str, str]]:
    estimate = api.estimated_start_at()
    if estimate is not None and estimate.starts_in > 0.5:
        return come_back_later(api)
    try:
        results = await api.run(search, query, deadline=0.5)
    except RejectedError:  # deadline unreachable, queue full, shutting down
        return come_back_later(api)
    except TimedOutError as exc:
        if exc.stage == "execution":  # it started and spent its credit
            return 504, {}
        return come_back_later(api)
    return 200, {"X-Results": str(len(results))}


async def main() -> None:
    async with ThroughputController(20, 1.0, strategy=SlidingWindow(), max_queued=100) as api:
        print(await search_endpoint(api, "limitful"))


asyncio.run(main())
```

### Change the rate at runtime

```python
import asyncio

from limitful import ThroughputController, TokenBucket


async def main() -> None:
    async with ThroughputController(
        100, 1.0, strategy=TokenBucket(capacity=100), max_queued=1_000
    ) as api:
        generation = api.snapshot().generation
        generation = await api.update(
            limit=200, strategy=TokenBucket(capacity=200), expected_generation=generation
        )
        print("now at generation", generation)


asyncio.run(main())
```

`update` validates first and swaps atomically. Raising the rate creates no
retroactive credits; lowering a queue bound drops no accepted job; a committed
start is never revoked. A stale `expected_generation` raises `ValueError`.

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `limit` | `int`, positional or keyword | **required** | Credits per period |
| `per` | `float \| timedelta`, positional or keyword | **required** | The period |
| `strategy` | `FixedWindow \| SlidingWindow \| TokenBucket` | **required**, no default ([D-178](../../decisions.md#d-178-throughputcontroller-ships-caller-selected-throughput-strategies)) | How credits are measured. `TokenBucket(capacity, initial_tokens=None)` sets burst size |
| `max_queued` | `int` | `1024` ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Queue capacity |
| `overflow` | `Reject \| Wait \| UnboundedWait` | `Reject()` | Full-queue behavior |
| `pre_admission_timeout`, `queue_wait_timeout` | `float \| timedelta \| None` | `None` | Stage timeouts |
| `execution_timeout` | `float \| timedelta \| None` | `None`: no execution timeout (D-240) | Cancels the running job |
| `graceful_shutdown_period` | `float \| timedelta \| None` | `None` | On shutdown, how long running jobs get before they are cancelled; their callers hear at once and `aclose` waits for the jobs to end; must be positive ([controller.md](./controller.md#lifecycle)) |
| `minimum_start_spacing` | `float \| timedelta \| None` | `None` | Minimum time between two starts |
| `smooth` | `bool` | `False` | Spread starts evenly through the period |
| `quota` | `ManualQuota(capacity, initial_credits)` \| `RefillQuota(capacity, initial_credits, credits, every)` \| `ResetQuota(capacity, credits, every)` \| `None` | `None` | Stored allowance independent of the pace. `every` is counted from the controller's activation on its `clock`; wall-clock alignment is `Undecided` |
| `adaptive` | `AdaptiveCapacityPolicy \| None` | `None` (off) | Moves the effective rate; `limit` is then the hard ceiling (D-266) |
| `classify` | `Callable[[Exception], OutcomeClass] \| None` | `None` | Feeds the adaptive policy |
| `synchronization` | `SynchronizationScope \| None` | `None` | Share the rate across processes |
| `clock` | `Clock \| None` | loop clock | Time source |
| `name` | `str \| None` | generated | Labels events and snapshots |

Per call: `cost` (default `1`, a positive `int`), `priority`, `deadline`, `id`.
Methods beyond the shared surface, both coroutines:

| Method | Returns | Meaning |
| --- | --- | --- |
| `await update(*, limit=None, per=None, strategy=None, max_queued=None, expected_generation=None)` | `int`, the new generation | Validates, then swaps atomically; a stale `expected_generation` raises `ValueError` |
| `await adjust_quota(delta: int)` | `int`, the new quota balance | Adds credits (capped at `capacity`); oversized subtraction clamps at zero; `ValueError` without a quota |

`snapshot().quota` is a `QuotaSnapshot(balance, capacity, next_boundary_in)` or
`None`; it is a different balance from `available_credits`, the pace's credits
in the current window.

## Errors and outcomes

```python
import asyncio

from limitful import (
    DeadlineUnreachableError,
    InvalidJobOptionsError,
    QueueFullError,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
)


async def charge_api_call(account: str) -> None:
    await asyncio.sleep(0)


async def call(api: ThroughputController, account: str, cost: int) -> str:
    try:
        await api.run(charge_api_call, account, cost=cost, deadline=2.0)
        return "ok"
    except DeadlineUnreachableError:
        return "cannot start within 2 s; rejected without queueing"
    except QueueFullError:
        return "queue full"
    except TimedOutError as exc:
        return f"timed out during {exc.stage}"
    except InvalidJobOptionsError as exc:  # cost <= 0, or more than the bucket can ever hold
        return f"bad cost: {exc.reason}"


async def main() -> None:
    async with ThroughputController(10, 1.0, strategy=SlidingWindow(), max_queued=100) as api:
        print(await call(api, "acct-1", cost=3))
        print(await call(api, "acct-1", cost=0))


asyncio.run(main())
```

`DeadlineUnreachableError` is sound here: the controller can prove the earliest
start is too late ([D-115](../../decisions.md#d-115-deadline-aware-admission-rejects-at-submission-with-controller-bounded-accuracy)).

## Cancellation and deadlines

- Cancelling a caller whose job is queued removes it **before** any credit is
  spent; cancellation and launch race through one atomic transition.
- Once launched, the credit is spent and never refunded. The job runs in a
  controller-owned task; cancelling its caller cancels that task at once, and
  the caller hears without waiting for it ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped),
  [PY-001](./decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).
- Shutdown treats running jobs as on every controller:
  `graceful_shutdown_period=` ([controller.md](./controller.md#lifecycle)).
- `deadline=` is checked at submission (sound rejection) and again at launch.

```python
import asyncio

from limitful import FixedWindow, ThroughputController


async def notify(user_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with ThroughputController(1, 10.0, strategy=FixedWindow(), max_queued=10) as api:
        await api.run(notify, "u-1")  # spends the only credit in this window
        waiting = asyncio.create_task(api.run(notify, "u-2"))
        await asyncio.sleep(0.1)
        waiting.cancel()  # removed while queued: no credit spent
        await asyncio.gather(waiting, return_exceptions=True)
        print(api.snapshot().totals.cancelled)


asyncio.run(main())
```

## Composition

```python
import asyncio

import httpx

import limitful
from limitful import RateController, SlidingWindow, ThroughputController


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://vendor.example.com") as http,
        ThroughputController(100, 1.0, strategy=SlidingWindow(), max_queued=1_000) as starts,
        RateController(32, max_queued=1_000) as connections,
    ):

        @limitful.retry(attempts=3, delay=0.5, on=httpx.TransportError)
        @starts.wrap
        @connections.wrap
        async def lookup(record_id: str) -> str:
            response = await http.get(f"/records/{record_id}")
            response.raise_for_status()
            return str(response.json()["name"])

        print(await lookup("rec-1"))


asyncio.run(main())
```

- **Throughput outside concurrency**: the job waits for a start permit without
  holding a connection slot; the inner queue may then delay the real start.
  Reversing the order inverts that trade-off. Exact atomic enforcement of both
  gates needs a composite admission protocol that does not exist yet.
- **Retry outermost**: every attempt spends its own credits and re-enters
  admission. Retry *inside* `wrap` is usually wrong here: later attempts would
  bypass the time gate, one credit would pay for several calls, and backoff
  would hold the job. It is right only when one start must stand for the whole
  logical operation ([retry-decorator.md](./retry-decorator.md#composition)).

## Observability

```python
import asyncio

from limitful import CreditsSpent, JobRejected, LimitfulEvent, SlidingWindow, ThroughputController


def watch_budget(event: LimitfulEvent) -> None:
    match event:
        case CreditsSpent(cost=cost, remaining=remaining):
            print(f"spent {cost}, {remaining} left in this window")
        case JobRejected(reason=reason):
            print("rejected:", reason)
        case _:
            pass


async def ping() -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with ThroughputController(
        5, 1.0, strategy=SlidingWindow(), max_queued=10, name="pings"
    ) as api:
        with api.subscribe(watch_budget):
            await asyncio.gather(*(api.run(ping) for _ in range(3)))
        snapshot = api.snapshot()
        print(
            snapshot.strategy,
            snapshot.available_credits,
            snapshot.next_eligible_in,
            snapshot.queued,
        )


asyncio.run(main())
```

`ThroughputControllerSnapshot` adds `limit`, `per`, `effective_limit`,
`strategy`, `available_credits` (the pace's window), `next_eligible_in`,
`quota` (the stored allowance, or `None`), and `generation` to the common
fields. `CreditsSpent` is added to the common events.

## Testing

```python
import asyncio

from limitful import ResetQuota, SlidingWindow, ThroughputController
from limitful.testing import ManualClock, settle


async def test_third_start_waits_for_the_window() -> None:
    clock = ManualClock()
    started: list[float] = []

    async def job() -> None:
        started.append(clock.now())

    async with ThroughputController(
        2, 1.0, strategy=SlidingWindow(), max_queued=10, clock=clock
    ) as api:
        tasks = [asyncio.create_task(api.run(job)) for _ in range(3)]
        await settle()
        assert started == [0.0, 0.0]  # two credits in the first second

        await clock.advance(0.999)
        assert len(started) == 2  # never early

        await clock.advance(0.001)
        await asyncio.gather(*tasks)
        assert started == [0.0, 0.0, 1.0]


async def test_reset_quota_refills_at_its_boundary_not_before() -> None:
    clock = ManualClock()
    started: list[float] = []

    async def job() -> None:
        started.append(clock.now())

    async with ThroughputController(
        10,
        1.0,
        strategy=SlidingWindow(),
        max_queued=10,
        quota=ResetQuota(capacity=2, credits=2, every=60.0),  # anchored at activation, t=0
        clock=clock,
    ) as api:
        tasks = [asyncio.create_task(api.run(job)) for _ in range(3)]
        await settle()
        snapshot = api.snapshot()
        assert started == [0.0, 0.0]  # the pace allows 10; the quota allows 2
        assert snapshot.quota is not None and snapshot.quota.balance == 0
        assert snapshot.available_credits == 8  # two separate balances

        await clock.advance(59.999)
        assert len(started) == 2  # never early

        await clock.advance(0.001)
        await asyncio.gather(*tasks)
        assert started == [0.0, 0.0, 60.0]
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Construction | `createThroughputController({ limit, per, strategy })` | options record | `ThroughputController(limit, per, strategy=...)` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Strategy | `{ type: "sliding-window" }` | strategy type | `SlidingWindow()`, `FixedWindow()`, `TokenBucket(capacity=...)` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Estimate | `estimateStart` → `now \| at \| unknown` | `EstimatedStartAt` | `estimated_start_at()` → `StartEstimate \| None` | Contract name |
| Update | `update({ expectedGeneration, ... })` → `Outcome` | — | `await update(..., expected_generation=...)` → generation, or `ValueError` | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
| Durations | Milliseconds | `TimeSpan` | Seconds or `timedelta` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Cancellation | `AbortSignal` | Token | Task cancellation | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
