# AsyncAccumulator

`AsyncAccumulator` collects single items from many concurrent callers, calls
your batch function **once per batch**, and gives each caller back its own
result. It is the DataLoader pattern (`await loader.load(key)`) with a bounded
queue, stage timeouts, compensation, and a lifecycle
([PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take)).

## Quick start

```python
import asyncio
from collections.abc import Sequence

import httpx

from limitful import AsyncAccumulator


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://users.example.com") as http:

        async def load_users(user_ids: Sequence[str]) -> list[dict[str, object] | Exception]:
            response = await http.get("/users", params={"ids": ",".join(user_ids)})
            response.raise_for_status()
            found = {user["id"]: user for user in response.json()}
            return [found.get(user_id, KeyError(user_id)) for user_id in user_ids]

        async with AsyncAccumulator(
            load_users, max_batch_size=100, accumulation_interval=0.01, max_queued=10_000
        ) as users:
            ana, li = await asyncio.gather(
                users.submit("u-1"), users.submit("u-2")
            )  # one HTTP call
            print(ana["name"], li["name"])


asyncio.run(main())
```

The batch function returns one entry per input, in input order: a value, or an
`Exception` instance for that item alone. Each caller gets its value or has
its exception raised.

## How it behaves

- A batch closes when it reaches `max_batch_size`, when the
  `accumulation_interval` that began with its first item elapses, on
  `flush()`, or at shutdown ([D-131](../../decisions.md#d-131-batches-flush-on-size-weight-interval-manual-request-or-shutdown)).
- Exactly one batch-function call per batch (D-040). It runs as soon as a batch
  slot is free; up to `max_concurrent_batches` run at once.
- The interval runs only while a batch slot is free. When every slot was busy
  and one frees, what is queued leaves at once, whether it was left behind a
  full batch or arrived meanwhile: it has already waited (D-046). An item that
  arrives while a slot is free gets the whole interval.
- `flush()` closes the current batch and waits for everything submitted so far,
  including callers still waiting for room under `overflow=Wait(...)`. Such a
  caller is waited for once it is admitted; if it is refused, times out, or is
  cancelled first, the flush no longer waits for it.
- Wrong result count in positional mode fails the whole batch with
  `ContractViolationError`, unless `mismatch="fail-missing"` maps the returned
  prefix and fails only the rest ([D-181](../../decisions.md#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default)).
- A batch function that raises fails every item in that batch with that
  exception (D-045). `BatchFinished.error` carries it (or the contract violation)
  even when every caller has already left; if nobody is subscribed and no caller
  received it, it goes to the loop's exception handler.
- A queued item that times out or is cancelled is removed and never joins a
  batch (INV-7). Once its batch is running, an item's own cancellation or
  timeout settles that caller only; it never cancels the shared batch (D-187).
- An optional `controller` gates each batch call as one job (D-180); an
  optional `compensate` runs once per affected batch (D-188). Never combine
  `controller=` with a retrying batch function: see [Composition](#composition).
- A setup that runs but cannot do what it says warns with `LimitfulWarning` at
  the constructor call: `max_queued` below `max_batch_size` (a batch can never
  fill; note that the default is 1024), and `queue_wait_timeout` not longer than
  `accumulation_interval` (a batch that does not fill times out instead of
  running).

Full contract: [AsyncAccumulator](../../utilities/async-accumulator.md).

## Recipes

### Batch database inserts from many producers

```python
import asyncio
import sqlite3
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass

from limitful import AsyncAccumulator


@dataclass(frozen=True, slots=True)
class ClickEvent:
    user_id: str
    url: str


def insert_rows(rows: Sequence[ClickEvent]) -> list[bool | Exception]:
    # closing() closes the connection; `with db` commits or rolls back the transaction
    with closing(sqlite3.connect("clicks.db")) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS clicks (user_id TEXT, url TEXT)")
        db.executemany("INSERT INTO clicks VALUES (?, ?)", [(r.user_id, r.url) for r in rows])
    return [True for _ in rows]


async def write_batch(rows: Sequence[ClickEvent]) -> list[bool | Exception]:
    return await asyncio.to_thread(insert_rows, rows)  # one transaction per batch, off the loop


async def producer(clicks: AsyncAccumulator[ClickEvent, bool], user_id: str) -> None:
    for n in range(20):
        await clicks.submit(ClickEvent(user_id, f"/page/{n}"))


async def main() -> None:
    async with AsyncAccumulator(
        write_batch,
        max_batch_size=500,
        accumulation_interval=0.25,
        max_queued=50_000,
        name="clicks",
    ) as clicks:
        await asyncio.gather(*(producer(clicks, f"u-{n}") for n in range(50)))
    # leaving the block flushed the last partial batch and waited for it (drain)


asyncio.run(main())
```

### Keyed results from a bulk API that reorders or omits items

Pass `key=` and return a mapping from that key to a value or an exception. The
key must identify the **whole** request: here a price depends on the SKU *and*
the currency, so the key is the pair. Fill in an exception for an entry you
know is missing; a key you forget fails the whole batch (D-181).

```python
import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import httpx

from limitful import AsyncAccumulator


@dataclass(frozen=True, slots=True)
class PriceQuery:
    sku: str
    currency: str


def price_key(query: PriceQuery) -> tuple[str, str]:
    return (query.sku, query.currency)


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://pricing.example.com") as http:

        async def bulk_prices(
            queries: Sequence[PriceQuery],
        ) -> Mapping[tuple[str, str], float | Exception]:
            response = await http.post(
                "/bulk", json=[{"sku": q.sku, "currency": q.currency} for q in queries]
            )
            response.raise_for_status()
            prices: dict[tuple[str, str], float | Exception] = {
                (row["sku"], row["currency"]): float(row["price"]) for row in response.json()
            }
            for query in queries:
                missing = LookupError(f"no {query.currency} price for {query.sku}")
                prices.setdefault(price_key(query), missing)
            return prices

        async with AsyncAccumulator(
            bulk_prices,
            key=price_key,
            max_batch_size=200,
            accumulation_interval=0.02,
            max_queued=20_000,
        ) as pricing:
            eur, usd = await asyncio.gather(
                pricing.submit(PriceQuery("SKU-1", "EUR")),
                pricing.submit(PriceQuery("SKU-1", "USD")),
            )  # one call; each caller gets its own currency, whatever the response order
            print(eur, usd)


asyncio.run(main())
```

### Limit concurrent batches with a shared controller

The controller is borrowed: each batch call is one job under it, and the
accumulator never closes it. This is the right shape only when the batch
function does not retry; a retrying batch goes through `policy(gate.wrap(batch))`
instead ([Composition](#composition)). A controller whose `run` needs more than
the function, such as `GroupedRateController` with its `group=`, is refused with
a `TypeError` at construction.

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator, RateController


async def embed(texts: Sequence[str]) -> list[list[float] | Exception]:
    await asyncio.sleep(0.01)
    return [[float(len(text))] for text in texts]


async def main() -> None:
    async with (
        RateController(2, max_queued=100, name="embedding-gpu") as gpu,
        AsyncAccumulator(
            embed,
            max_batch_size=64,
            accumulation_interval=0.05,
            max_queued=10_000,
            max_concurrent_batches=4,
            controller=gpu,  # at most 2 batches on the GPU at once; embed is not retried
        ) as embedder,
    ):
        vectors = await asyncio.gather(*(embedder.submit(f"doc {n}") for n in range(200)))
        print(len(vectors))


asyncio.run(main())
```

### Compensate a batch whose callers gave up

A caller can stop waiting after its batch has started: its own cancellation,
`item_execution_timeout`, `batch_execution_timeout`, or cancel-pending
shutdown. Except under cancel-pending shutdown, which cancels the batch, the
batch function keeps running (D-187). Either way the seat may really be held. `compensate` runs **once per affected batch**,
after the batch function finally returns or raises, and receives **only the
affected items**. An item whose caller received its result is never in
`affected`, so releasing every hold in it cannot undo another caller's success.

```python
import asyncio
from collections.abc import Sequence

import httpx

from limitful import AsyncAccumulator, Compensation, TimedOutError


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://tickets.example.com") as http:

        async def reserve_seats(seat_ids: Sequence[str]) -> list[str | Exception]:
            response = await http.post("/holds", json={"seats": list(seat_ids)})
            response.raise_for_status()
            holds: dict[str, str] = response.json()["holds"]  # seat id -> hold id
            return [holds.get(seat, LookupError(f"seat {seat} is taken")) for seat in seat_ids]

        async def release_unwanted_holds(context: Compensation[str, str]) -> None:
            for affected in context.affected:  # only callers who stopped waiting
                match affected.result:
                    case str() as hold_id:  # the batch returned a hold nobody will use
                        response = await http.delete(f"/holds/{hold_id}")
                    case (
                        _
                    ):  # the batch raised or returned no hold: release by seat, a no-op if none
                        response = await http.post(
                            "/holds/release",
                            json={"seat": affected.item, "batch": context.batch_id},
                        )
                response.raise_for_status()  # a failure becomes a CompensationFailed event

        async with AsyncAccumulator(
            reserve_seats,
            max_batch_size=20,
            accumulation_interval=0.01,
            max_queued=1_000,
            item_execution_timeout=2.0,  # a caller waits at most 2 s once its batch runs
            compensate=release_unwanted_holds,
        ) as seats:
            try:
                print("held", await seats.submit("12A"))
            except TimedOutError as exc:
                print("gave up during", exc.stage, "- compensation releases the hold")
        # leaving the block waited for the batch and for every pending compensation


asyncio.run(main())
```

| `Compensation` field | Meaning |
| --- | --- |
| `batch_id` | The batch, as in `BatchStarted` and `BatchFinished` |
| `batch_size` | How many items the batch function received |
| `affected` | One `AffectedItem` per item whose caller did not receive its entry |
| `batch_error` | The batch function's exception when it raised or was cancelled, else `None` |
| `batch_timed_out` | `True` when `batch_execution_timeout` settled the callers |

| `AffectedItem` field | Meaning |
| --- | --- |
| `item` | The submitted item |
| `job_id` | The item's id, as in `JobFinished` |
| `reason` | `"caller-cancelled"`, `"caller-timed-out"`, `"batch-timed-out"`, or `"instance-cancelled"` |
| `result` | The batch's entry for this item; the batch's exception when it raised, was cancelled, or returned no entry |

Compensation must be safe when nothing happened: a failed batch may or may not
have done its work. A compensation failure emits `CompensationFailed`, whose
`error` is what `compensate` raised and whose `affected` is a tuple of the
affected items it was given; with no subscriber, the error goes to the loop's
exception handler instead. It is never retried and never changes an outcome a
caller already received. `compensate` must be an `async def` function (or an
object with an async `__call__`): a plain one is refused at construction. Wrap `compensate` in `limitful.retry(...)`
yourself if it should retry.

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `batch` (positional) | `Callable[[Sequence[I]], Awaitable[Sequence[T \| Exception]]]`, or `Mapping` results with `key=` | **required** | One call per batch |
| `max_batch_size` | `int` | **required** while `Undecided` | Items per batch |
| `accumulation_interval` | `float \| timedelta` | **required** while `Undecided` | Window that starts with a batch's first item. The name is TypeScript's; other Python utilities call a period `every` (`Probe(every=...)`, `heartbeat_every`), so the difference is inherited, not a second meaning |
| `max_queued` | `int` | `1024` ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Queue capacity |
| `key` | `Callable[[I], Hashable] \| None` | `None` (positional correlation) | Keyed correlation |
| `mismatch` | `"fail-batch" \| "fail-missing"` | `"fail-batch"` | Positional count mismatch policy |
| `max_concurrent_batches` | `int \| None` | `Undecided` (candidate: 1); pass it explicitly when it matters | Batches running at once |
| `overflow` | `Reject \| Wait \| UnboundedWait` | `Reject()` | Full-queue behavior |
| `pre_admission_timeout`, `queue_wait_timeout` | `float \| timedelta \| None` | `None` | Stage timeouts |
| `item_execution_timeout` | `float \| timedelta \| None` | `None` | Settles one caller once its batch runs; never cancels the batch |
| `batch_execution_timeout` | `float \| timedelta \| None` | `None` | Settles the batch's callers; whole-batch timeout semantics beyond that are `Undecided` |
| `compensate` | `Callable[[Compensation[I, T]], Awaitable[None]] \| None` | `None` | Runs once per affected batch, with only the affected items ([fields](#compensate-a-batch-whose-callers-gave-up)) |
| `controller` | [`Controller`](./controller.md#the-shared-surface-as-a-type) `\| None` | `None` | Runs each batch call as one job under a borrowed controller. Not with a retrying batch |
| `clock` | `Clock \| None` | loop clock | Time source |
| `name` | `str \| None` | generated | Labels events |

Methods: `await submit(item, *, id=None)`, `await flush()`, `snapshot()`,
`subscribe(listener)`, `await aclose(mode=...)`, `async with`.

## Errors and outcomes

```python
import asyncio
from collections.abc import Sequence

from limitful import (
    AsyncAccumulator,
    ContractViolationError,
    JobCancelledError,
    QueueFullError,
    TimedOutError,
)


async def lookup(ids: Sequence[int]) -> list[str | Exception]:
    await asyncio.sleep(0)
    return [f"item-{i}" if i >= 0 else ValueError(f"negative id {i}") for i in ids]


async def get(items: AsyncAccumulator[int, str], item_id: int) -> str:
    try:
        return await items.submit(item_id)
    except ValueError as exc:  # this item's own failure, returned as an exception instance
        return f"bad item: {exc}"
    except ContractViolationError:  # the batch returned the wrong number of results
        return "batch contract violated"
    except QueueFullError:
        return "accumulator is full"
    except TimedOutError as exc:
        return f"timed out during {exc.stage}"
    except JobCancelledError:
        return "cancelled by shutdown"


async def main() -> None:
    async with AsyncAccumulator(
        lookup, max_batch_size=10, accumulation_interval=0.01, max_queued=100
    ) as items:
        print(await asyncio.gather(get(items, 1), get(items, -1)))


asyncio.run(main())
```

A returned value that is itself an `Exception` instance is always treated as
that item's failure.

## Cancellation and deadlines

| An item is | Its caller's cancellation or timeout |
| --- | --- |
| Queued | Removes it; it never joins a batch (INV-7) |
| In a running batch | Settles that caller at once; the batch continues and the item's later result is discarded (D-187), then offered to `compensate` |

`aclose(mode="cancel-pending")` is instance-wide cancellation: queued items fail
with `JobCancelledError(stage="queued")`, running batch tasks are cancelled,
their callers get `JobCancelledError(stage="executing")`, and pending
compensation is awaited before `aclose` returns. Like a controller's
cancel-pending, it stops running work, but always at once: accumulators have no
`graceful_shutdown_period` (D-187, D-248).

Do not await `aclose` from inside `compensate`, or from inside the batch function
as a drain: the shutdown would wait for the very call that is waiting for it. The
accumulator does not detect this.

The example below holds the only batch slot with a slow export, so the second
item really is queued when its caller's timeout fires:

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator, TimedOutError


async def main() -> None:
    started = asyncio.Event()
    release = asyncio.Event()
    exported: list[list[str]] = []

    async def export_rows(row_ids: Sequence[str]) -> list[str | Exception]:
        exported.append(list(row_ids))
        started.set()
        await release.wait()  # a slow warehouse export
        return [f"exported {row_id}" for row_id in row_ids]

    async with AsyncAccumulator(
        export_rows,
        max_batch_size=1,  # every item is its own batch, so the queue is easy to see
        accumulation_interval=0.01,
        max_queued=100,
        max_concurrent_batches=1,
        item_execution_timeout=0.2,
    ) as exports:
        running = asyncio.create_task(exports.submit("row-1"))
        await started.wait()  # row-1's batch is running and holds the only batch slot
        try:
            async with asyncio.timeout(0.05):
                await exports.submit("row-2")  # queued behind row-1's batch
        except TimeoutError:
            print("row-2 was removed while queued; it will never be exported")
        try:
            print(await running)
        except TimedOutError as exc:  # stage "execution": the batch itself keeps running
            print("row-1's caller stopped waiting during", exc.stage)
        finally:
            release.set()
    print(exported)  # [['row-1']]: row-2 never reached the batch function


asyncio.run(main())
```

## Composition

**Retry a whole batch** by passing `policy(gate.wrap(batch))` as the batch
function, with no `controller=`. Each attempt is a separate job under `gate`:
it is re-admitted, it pays for its own start, and the backoff between attempts
holds no slot (INV-6). Retry an idempotent call: a read, or a write keyed by
an idempotency key.

```python
import asyncio
from collections.abc import Sequence

import httpx

import limitful
from limitful import AsyncAccumulator, RateController


async def main() -> None:
    policy = limitful.retry(attempts=3, delay=0.2, on=httpx.TransportError)
    async with (
        httpx.AsyncClient(base_url="https://catalog.example.com") as http,
        RateController(4, max_queued=100, name="catalog-api") as catalog,
    ):

        async def bulk_titles(skus: Sequence[str]) -> list[str | Exception]:
            response = await http.get("/products", params={"skus": ",".join(skus)})  # a read
            response.raise_for_status()
            titles: dict[str, str] = response.json()
            return [titles.get(sku, LookupError(sku)) for sku in skus]

        async with AsyncAccumulator(
            policy(catalog.wrap(bulk_titles)),  # retry outside the limit, around the whole batch
            max_batch_size=100,
            accumulation_interval=0.02,
            max_queued=10_000,
        ) as titles:
            print(await asyncio.gather(titles.submit("SKU-1"), titles.submit("SKU-2")))


asyncio.run(main())
```

The accumulator is entered after the controller, so it exits (and drains its
last batches) first.

**Limit callers entering the accumulator** with a *different* controller from
any that gates batch calls. This bounds how many callers wait inside the
accumulator; batches form from whoever got in.

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator, RateController


async def bulk_geocode(addresses: Sequence[str]) -> list[tuple[float, float] | Exception]:
    await asyncio.sleep(0)  # one call to the geocoding service for the whole batch
    return [(38.7, -9.1) for _ in addresses]


async def main() -> None:
    async with (
        RateController(50, max_queued=1_000, name="geocode-callers") as callers,
        AsyncAccumulator(
            bulk_geocode, max_batch_size=100, accumulation_interval=0.05, max_queued=10_000
        ) as geocoder,
    ):
        geocode = callers.wrap(geocoder.submit)  # at most 50 callers inside the accumulator
        print(await geocode("Rua Augusta 1, Lisboa"))


asyncio.run(main())
```

| Composition | Effect |
| --- | --- |
| `controller=gate` | Each batch call is one job under `gate`. Only for a batch function that does not retry |
| `policy(gate.wrap(batch))` as the batch | The whole batch is retried; each attempt is re-admitted and holds nothing during backoff |
| `other.wrap(acc.submit)` | Limits callers entering; batches form from what gets in |
| `policy(acc.submit)` | One caller retried; it re-enters accumulation and may land in a different batch ([retry-decorator.md](./retry-decorator.md#retry-one-callers-item)) |
| `controller=gate` around `policy(batch)` | **Usually wrong.** The slot is held across every backoff (the controller cannot see the attempts, so INV-6 does not cover them), and one start pays for several calls. Only when one slot must stand for the whole batch, retries included |
| `gate.wrap(acc.submit)` **and** `controller=gate` | **Anti-example: deadlock.** Submitters can hold every slot while their batch waits for one. With one slot and `max_batch_size=1`, the first submitter blocks its own batch forever |

## Observability

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator, BatchFinished, BatchStarted, LimitfulEvent


def batches(event: LimitfulEvent) -> None:
    match event:
        case BatchStarted(size=size, reason=reason):
            print(f"batch of {size} closed by {reason}")
        case BatchFinished(outcome=outcome, duration=duration):
            print(f"batch {outcome} in {duration:.3f}s")
        case _:
            pass


async def double(values: Sequence[int]) -> list[int | Exception]:
    await asyncio.sleep(0)
    return [v * 2 for v in values]


async def main() -> None:
    async with AsyncAccumulator(
        double, max_batch_size=3, accumulation_interval=0.05, max_queued=100
    ) as acc:
        with acc.subscribe(batches):
            await asyncio.gather(*(acc.submit(n) for n in range(7)))
        snapshot = acc.snapshot()
        print(
            snapshot.queued,
            snapshot.current_batch_size,
            snapshot.in_flight_batches,
            snapshot.totals.succeeded,
        )


asyncio.run(main())
```

Events: `JobQueued`, `JobRejected`, `JobFinished` (per item), `BatchStarted`
(with `reason`: size, weight, interval, flush, shutdown), `BatchFinished`,
`CompensationFailed`, `StateChanged`.

## Testing

```python
import asyncio
from collections.abc import Mapping, Sequence

from limitful import AsyncAccumulator
from limitful.testing import ManualClock, settle


async def test_partial_batch_flushes_when_the_window_ends() -> None:
    clock = ManualClock()
    calls: list[list[str]] = []

    async def record(items: Sequence[str]) -> list[str | Exception]:
        calls.append(list(items))
        return [item.upper() for item in items]

    async with AsyncAccumulator(
        record, max_batch_size=3, accumulation_interval=0.5, max_queued=10, clock=clock
    ) as acc:
        first = [asyncio.create_task(acc.submit(x)) for x in ("a", "b", "c", "d")]
        await settle()
        # closed by size; "d" had to wait for the slot, so it left as soon as it freed
        assert calls == [["a", "b", "c"], ["d"]]
        assert await asyncio.gather(*first) == ["A", "B", "C", "D"]

        later = asyncio.create_task(acc.submit("e"))  # the slot is free
        await settle()
        await clock.advance(0.499)
        assert len(calls) == 2  # "e" is still accumulating
        await clock.advance(0.001)
        assert await later == "E"  # closed by the interval

        await acc.flush()  # empty flush is a no-op
        assert len(calls) == 3


async def test_keyed_results_follow_the_key_not_the_order() -> None:
    clock = ManualClock()

    async def reversed_prices(
        queries: Sequence[tuple[str, str]],
    ) -> Mapping[tuple[str, str], float | Exception]:
        rates = {"EUR": 9.0, "USD": 10.0}
        return {query: rates[query[1]] for query in reversed(queries)}

    async with AsyncAccumulator(
        reversed_prices,
        key=lambda query: query,
        max_batch_size=2,
        accumulation_interval=1.0,
        max_queued=10,
        clock=clock,
    ) as pricing:
        eur, usd = await asyncio.gather(
            pricing.submit(("SKU-1", "EUR")), pricing.submit(("SKU-1", "USD"))
        )
    assert (eur, usd) == (9.0, 10.0)  # one SKU, two currencies, never confused
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Per-item failure | `Outcome` per item | `Result` per item | `Exception` instance in the result list (DataLoader) | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
| Keyed correlation | `inputKey` + `outputKey` | keyed mode | `key=` + `Mapping` result | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
| Batch context | `{ batchId, signal }` argument | token | Task cancellation; `current_job()` | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
| Construction | `createAsyncAccumulator(batch, options)` | constructor | `AsyncAccumulator(batch, ...)` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Lifecycle | `close({ mode })` | `DisposeAsync` | `async with`, `aclose(mode=...)` | [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed) |
