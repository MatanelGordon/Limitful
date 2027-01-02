# WeightedAsyncAccumulator

`WeightedAsyncAccumulator` is an [AsyncAccumulator](./async-accumulator.md)
whose batches close against a **weight budget** (tokens, bytes, rows) instead
of, or as well as, an item count. A batch never exceeds `max_batch_weight`
(INV-9); the only exception is one over-max item running alone when you allow
it. Everything else (correlation, timeouts, compensation, lifecycle) is
inherited unchanged.

## Quick start

```python
import asyncio
from collections.abc import Sequence

from limitful import WeightedAsyncAccumulator


def token_upper_bound(text: str) -> int:
    # A byte-level BPE tokenizer (the GPT family) never emits more tokens than
    # the text has UTF-8 bytes, so this bound is safe, if pessimistic.
    return max(1, len(text.encode()))


async def embed(texts: Sequence[str]) -> list[list[float] | Exception]:
    await asyncio.sleep(0)  # one embeddings API call for the whole batch
    return [[float(token_upper_bound(text))] for text in texts]


async def main() -> None:
    async with WeightedAsyncAccumulator(
        embed,
        weight=token_upper_bound,
        max_batch_weight=8_000,
        over_max="reject",
        accumulation_interval=0.02,
        max_queued=10_000,
    ) as embedder:
        vector = await embedder.submit("Limitful keeps async work inside limits")
        print(vector)


asyncio.run(main())
```

A weight must never **under**-count: INV-9 holds only for the weights you
return. Use an exact measure (the vendor's tokenizer, the bytes you will send)
or a proven upper bound, never an average such as "four characters per token".

## How it behaves

- `weight(item)` runs **once**, at `submit`, and is stored with the item; it is
  never recomputed (D-052). It must be pure and cheap.
- A batch closes when adding the next item would exceed `max_batch_weight`, at
  `max_batch_size` if set, at the end of the accumulation interval, on `flush()`,
  or at shutdown, whichever comes first.
- The item that did not fit stays first in line for the next batch; its
  queue-wait timeout keeps running and cancellation still removes it. As in
  [AsyncAccumulator](./async-accumulator.md#how-it-behaves), the interval runs
  only while a batch slot is free: after every slot was busy, the queue leaves
  as soon as one frees.
- An item heavier than `max_batch_weight` on its own: `over_max="reject"` fails
  that submission with `OverweightItemError`; `over_max="run-alone"` runs it in a
  batch of one (D-051).
- Weighted admission is atomic: two concurrent batches can never claim the same
  item (D-053).

Full contract: [WeightedAsyncAccumulator](../../utilities/weighted-async-accumulator.md).

## Recipes

### Stay under an embeddings API's tokens-per-request limit

The weight here is the UTF-8 byte count, a safe upper bound for byte-level BPE
tokenizers. For fuller batches, count exactly with the vendor's tokenizer (for
example `len(tiktoken.get_encoding("cl100k_base").encode(text))`); either way
the weight must not undercount.

```python
import asyncio
from collections.abc import Sequence

import httpx

from limitful import OverweightItemError, WeightedAsyncAccumulator

MAX_TOKENS_PER_REQUEST = 8_191  # the vendor's documented per-request limit


def token_upper_bound(text: str) -> int:
    return max(1, len(text.encode()))  # tokens <= UTF-8 bytes for byte-level BPE


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://llm.example.com") as http:

        async def embed_batch(texts: Sequence[str]) -> list[list[float] | Exception]:
            response = await http.post("/v1/embeddings", json={"input": list(texts)})
            response.raise_for_status()
            return [[float(x) for x in row["embedding"]] for row in response.json()["data"]]

        async with WeightedAsyncAccumulator(
            embed_batch,
            weight=token_upper_bound,
            max_batch_weight=MAX_TOKENS_PER_REQUEST,
            max_batch_size=2_048,
            over_max="reject",
            accumulation_interval=0.05,
            max_queued=50_000,
        ) as embedder:
            try:
                print(len(await embedder.submit("a short paragraph")))
                await embedder.submit("x" * 100_000)
            except OverweightItemError as exc:
                print(f"needs chunking: weight {exc.weight} > {exc.max_batch_weight}")


asyncio.run(main())
```

### Upload files in bundles of at most 5 MB

Weigh what goes on the wire. Each file is read **once, off the loop, before**
`submit`, so its weight and the bytes later sent are the same bytes, and a
per-part allowance covers the multipart headers. A fixed number of producers
bounds how many files sit in memory at once, instead of a `gather` over the
whole outbox. Files larger than the budget are uploaded alone
(`over_max="run-alone"`); the API accepts single large files.

```python
import asyncio
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path

import httpx

from limitful import WeightedAsyncAccumulator

REQUEST_LIMIT = 5_000_000  # bytes per bundle request
PART_OVERHEAD = 1_024  # multipart boundary and part headers per file: a generous bound
PRODUCERS = 16  # at most 16 files read into memory at once


@dataclass(frozen=True, slots=True)
class Upload:
    name: str
    data: bytes


def wire_size(upload: Upload) -> int:
    return len(upload.data) + len(upload.name.encode()) + PART_OVERHEAD


async def main() -> None:
    async with httpx.AsyncClient(base_url="https://storage.example.com") as http:

        async def upload_bundle(uploads: Sequence[Upload]) -> list[str | Exception]:
            files = [("files", (upload.name, upload.data)) for upload in uploads]
            response = await http.post("/bundles", files=files)
            response.raise_for_status()
            return [str(key) for key in response.json()["keys"]]

        async with WeightedAsyncAccumulator(
            upload_bundle,
            weight=wire_size,
            max_batch_weight=REQUEST_LIMIT - PART_OVERHEAD,  # room for the closing boundary
            max_batch_size=100,
            over_max="run-alone",
            accumulation_interval=0.2,
            max_queued=5_000,
            max_concurrent_batches=3,
        ) as bundles:

            async def producer(paths: Iterator[Path]) -> None:
                for path in paths:  # a shared iterator: each path is taken exactly once
                    try:
                        data = await asyncio.to_thread(path.read_bytes)  # never block the loop
                        key = await bundles.submit(Upload(path.name, data))
                        print(path.name, "->", key)
                    except (OSError, httpx.HTTPError) as exc:  # one file's failure, not the run's
                        print(path.name, "failed:", exc)

            outbox = iter(sorted(Path("outbox").glob("*.pdf")))
            async with asyncio.TaskGroup() as producers:
                for _ in range(PRODUCERS):
                    producers.create_task(producer(outbox))


asyncio.run(main())
```

### Bulk insert rows bounded by payload size, keyed by row id

```python
import asyncio
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from limitful import WeightedAsyncAccumulator


@dataclass(frozen=True, slots=True)
class Row:
    id: str
    payload: dict[str, str]


def size(row: Row) -> int:
    return len(json.dumps(row.payload))


async def bulk_upsert(rows: Sequence[Row]) -> Mapping[str, int | Exception]:
    await asyncio.sleep(0)  # one statement for the batch
    return {row.id: 1 for row in rows}


async def main() -> None:
    async with WeightedAsyncAccumulator(
        bulk_upsert,
        key=lambda row: row.id,
        weight=size,
        max_batch_weight=1_000_000,
        over_max="reject",
        accumulation_interval=0.1,
        max_queued=100_000,
    ) as upserts:
        print(await upserts.submit(Row("r-1", {"name": "Ana"})))


asyncio.run(main())
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `weight` | `Callable[[I], int]` | **required** | Positive integer weight, computed once at submit |
| `max_batch_weight` | `int` | **required** | The budget a batch never exceeds |
| `over_max` | `"reject" \| "run-alone"` | **required**: the portable default is `Undecided` ([open item](../../utilities/weighted-async-accumulator.md#open-items)) | What to do with an item heavier than the budget |
| `max_batch_size` | `int \| None` | `None` (weight only); portable default `Undecided` | Optional item-count bound as well |
| everything else | | as [AsyncAccumulator](./async-accumulator.md#options-and-defaults) | `accumulation_interval`, `max_queued`, `key`, `mismatch`, `max_concurrent_batches`, `overflow`, timeouts, `compensate`, `controller`, `clock`, `name` |

## Errors and outcomes

```python
import asyncio
from collections.abc import Sequence

from limitful import (
    InvalidJobOptionsError,
    OverweightItemError,
    QueueFullError,
    WeightedAsyncAccumulator,
)


def weigh(message: str) -> int:
    if not message:
        return 0  # invalid: weights must be positive
    return len(message.encode())


async def send_all(messages: Sequence[str]) -> list[bool | Exception]:
    await asyncio.sleep(0)
    return [True for _ in messages]


async def send(acc: WeightedAsyncAccumulator[str, bool], message: str) -> str:
    try:
        await acc.submit(message)
        return "sent"
    except OverweightItemError as exc:
        return f"too large ({exc.weight} bytes)"
    except InvalidJobOptionsError as exc:  # weight() returned a non-positive or non-int value
        return f"invalid weight: {exc.reason}"
    except QueueFullError:
        return "busy"


async def main() -> None:
    async with WeightedAsyncAccumulator(
        send_all,
        weight=weigh,
        max_batch_weight=64,
        over_max="reject",
        accumulation_interval=0.01,
        max_queued=100,
    ) as acc:
        print(await asyncio.gather(send(acc, "hi"), send(acc, "x" * 100), send(acc, "")))


asyncio.run(main())
```

If `weight` raises, its exception propagates from `submit` unchanged and the
item never enters the queue. Rejecting invalid weights at submission follows
the TypeScript draft; the portable spec has not yet ruled on it.

## Cancellation and deadlines

As in [AsyncAccumulator](./async-accumulator.md#cancellation-and-deadlines), plus:
a **carried-over** item is still queued, so its queue-wait timeout keeps running
and cancelling it removes it for good; drain flushes carried-over items as
further batches instead of discarding them.

```python
import asyncio
from collections.abc import Sequence

from limitful import TimedOutError, WeightedAsyncAccumulator


async def ship(parcels: Sequence[int]) -> list[str | Exception]:
    await asyncio.sleep(0.2)
    return [f"parcel-{kg}kg" for kg in parcels]


async def main() -> None:
    async with WeightedAsyncAccumulator(
        ship,
        weight=lambda kg: kg,
        max_batch_weight=30,
        over_max="reject",
        accumulation_interval=0.01,
        max_queued=100,
        max_concurrent_batches=1,
        queue_wait_timeout=0.1,
    ) as truck:
        results = await asyncio.gather(truck.submit(20), truck.submit(15), return_exceptions=True)
        for result in results:
            print("timed out while carried over" if isinstance(result, TimedOutError) else result)


asyncio.run(main())
```

## Composition

Each batch is one request to the LLM API, so a requests-per-minute budget
belongs around the batch call. Retry outside that limit: pass
`policy(rpm.wrap(batch))` as the batch function, with no `controller=`. Every
attempt is then one request charged against the budget, and the backoff holds
nothing (INV-6). Passing `controller=rpm` around `policy(batch)` instead is
the usually-wrong order: it would charge one start for up to three requests.

```python
import asyncio
from collections.abc import Sequence

import httpx

import limitful
from limitful import SlidingWindow, ThroughputController, WeightedAsyncAccumulator


def token_upper_bound(prompt: str) -> int:
    return max(1, len(prompt.encode()))  # tokens <= UTF-8 bytes for byte-level BPE


async def main() -> None:
    policy = limitful.retry(attempts=3, delay=1.0, on=httpx.TransportError)
    async with (
        httpx.AsyncClient(base_url="https://llm.example.com") as http,
        ThroughputController(
            60, 60.0, strategy=SlidingWindow(), max_queued=1_000, name="llm-rpm"
        ) as requests_per_minute,
    ):

        async def classify_batch(tickets: Sequence[str]) -> list[str | Exception]:
            response = await http.post("/v1/classify", json={"inputs": list(tickets)})
            response.raise_for_status()  # classification has no side effects: safe to retry
            return [str(label) for label in response.json()["labels"]]

        async with WeightedAsyncAccumulator(
            policy(requests_per_minute.wrap(classify_batch)),  # one request = one start
            weight=token_upper_bound,
            max_batch_weight=16_000,
            over_max="reject",
            accumulation_interval=0.1,
            max_queued=10_000,
        ) as tickets:
            print(await tickets.submit("My invoice shows the wrong VAT number"))


asyncio.run(main())
```

The rules are those of [AsyncAccumulator](./async-accumulator.md#composition):
`controller=` only for a batch function that does not retry, and never the same
controller around both `submit` and the batch.

## Observability

```python
import asyncio
from collections.abc import Sequence

from limitful import BatchStarted, ItemCarriedOver, LimitfulEvent, WeightedAsyncAccumulator


def watch(event: LimitfulEvent) -> None:
    match event:
        case BatchStarted(size=size, weight=weight, reason=reason):
            print(f"batch: {size} items, weight {weight}, closed by {reason}")
        case ItemCarriedOver(weight=weight, batch_weight=batch_weight):
            print(f"item of weight {weight} did not fit a batch at {batch_weight}")
        case _:
            pass


async def noop(items: Sequence[int]) -> list[int | Exception]:
    await asyncio.sleep(0)
    return list(items)


async def main() -> None:
    async with WeightedAsyncAccumulator(
        noop,
        weight=lambda n: n,
        max_batch_weight=10,
        over_max="run-alone",
        accumulation_interval=0.01,
        max_queued=100,
    ) as acc:
        with acc.subscribe(watch):
            await asyncio.gather(*(acc.submit(n) for n in (6, 6, 12)))
        print(acc.snapshot().queued_weight)


asyncio.run(main())
```

`AccumulatorSnapshot.queued_weight` is set for weighted accumulators.
`ItemCarriedOver` is the "batch exceeded" event; `BatchStarted(reason="weight")`
is "max batch".

## Testing

```python
import asyncio
from collections.abc import Sequence

from limitful import WeightedAsyncAccumulator
from limitful.testing import ManualClock, settle


async def test_weight_is_computed_once_and_batches_never_overshoot() -> None:
    clock = ManualClock()
    weighed: list[str] = []
    batches: list[list[str]] = []

    def weight(item: str) -> int:
        weighed.append(item)
        return len(item)

    async def record(items: Sequence[str]) -> list[str | Exception]:
        batches.append(list(items))
        return list(items)

    async with WeightedAsyncAccumulator(
        record,
        weight=weight,
        max_batch_weight=6,
        over_max="reject",
        accumulation_interval=1.0,
        max_queued=10,
        clock=clock,
    ) as acc:
        tasks = [asyncio.create_task(acc.submit(item)) for item in ("aaa", "bbb", "cc")]
        await settle()
        await clock.advance(1.0)
        await asyncio.gather(*tasks)

    assert weighed == ["aaa", "bbb", "cc"]  # once each, at submit
    assert batches == [["aaa", "bbb"], ["cc"]]  # 3 + 3 = 6; "cc" carried over
    assert all(sum(map(len, batch)) <= 6 for batch in batches)
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Over-max policy | `overMax: { type: "reject" \| "run-alone" }` | Strict / Flexible | `over_max="reject" \| "run-alone"` | Contract (TS) names |
| Over-max error | `reject` outcome | blocked | `OverweightItemError` (a `RejectedError`) | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Same resource as `AsyncAccumulator` | Same interface | Subclass | Subclass with extra keyword arguments | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
| Per-item failure | `Outcome` | `Result` | `Exception` instance in the results | [PY-018](./decisions.md#py-018-what-shape-do-the-accumulators-take) |
