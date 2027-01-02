# limitful

A bounded job queue and rate controller for `asyncio`. It limits how many calls
run at once, how many start per period, and how many may wait. Queued work is
never dropped without telling you. It needs Python 3.11 or later, is fully typed,
and has no runtime dependencies.

```text
pip install limitful                  # core, no dependencies
pip install "limitful[redis]"         # limitful.redis, over redis-py's asyncio client
pip install "limitful[prometheus]"    # limitful.prometheus, a prometheus_client collector
```

Full guide: [docs/python/v1](https://github.com/MatanelGordon/Limitful/tree/master/docs/python/v1).
Some of its pages also specify behavior that is not built yet; see
[Not in v1](#not-in-v1).

## RateController: how many at once

```python
import asyncio

from limitful import RateController


async def fetch(number: int) -> int:
    await asyncio.sleep(0.01)  # stands for a slow call
    return number * 2


async def main() -> None:
    async with RateController(4, max_queued=100) as limiter:
        results = await asyncio.gather(*(limiter.run(fetch, n) for n in range(10)))
    assert results == [n * 2 for n in range(10)]


asyncio.run(main())
```

A full queue raises `QueueFullError` by default. `overflow=Wait(max_waiting=...)`
makes callers wait for room instead. `wrap` turns a function into a limited one,
`slot()` limits a block of code, and `map` feeds an iterable through the queue.

## ThroughputController: how many per period

You choose the strategy: `FixedWindow()`, `SlidingWindow()` or
`TokenBucket(capacity=...)`. There is no default.

```python
import asyncio

from limitful import ThroughputController, TokenBucket


async def send(message: str) -> str:
    return message.upper()


async def main() -> None:
    # 20 starts per second, with a burst of at most 5.
    async with ThroughputController(20, 1.0, strategy=TokenBucket(capacity=5)) as limiter:
        sent = await asyncio.gather(*(limiter.run(send, f"m{n}") for n in range(10)))
    assert sent == [f"M{n}" for n in range(10)]


asyncio.run(main())
```

## DynamicGroupController: a limit per key

Groups are created when a key is first used and evicted after being idle. Each
group states its own queue bound. A group with queued or running work is never
evicted, and a new key is refused once `max_active_groups` is reached.

```python
import asyncio

from limitful import DynamicGroupController, GroupConfig


async def handle(tenant: str, number: int) -> str:
    await asyncio.sleep(0.01)
    return f"{tenant}:{number}"


def configure(tenant: str) -> GroupConfig:
    return GroupConfig.rate(2, max_queued=32)


async def main() -> None:
    async with DynamicGroupController(
        configure_group=configure,
        idle_time_to_live=300.0,
        max_active_groups=1000,
        global_concurrency=8,
    ) as tenants:
        limited = tenants.wrap(handle, group_by=lambda tenant, number: tenant)
        answers = await asyncio.gather(*(limited(t, n) for t in ("a", "b") for n in range(3)))
    assert answers[:2] == ["a:0", "a:1"]


asyncio.run(main())
```

`GroupConfig.throughput(limit, per, strategy=..., max_queued=...)` gives a group a
throughput limit instead. `GroupedRateController` is the counterpart for a fixed
set of groups.

## retry

By default: 3 attempts in total (the first call counts), 0.1 s apart.
Cancellation is never retried.

```python
import asyncio

from limitful import retry

calls = 0


@retry(attempts=3, delay=0.01)
async def flaky() -> str:
    global calls
    calls += 1
    if calls < 3:
        raise ConnectionError("try again")
    return "ok"


async def main() -> None:
    assert await flaky() == "ok"
    assert calls == 3


asyncio.run(main())
```

A function made by `retry` can be submitted to a controller. It then holds one
slot across its attempts and backoff. Apply `retry` outside a wrapped controller
call if the slot should be free during backoff.

## Accumulators: batch single calls

`AsyncAccumulator` collects items into batches. `WeightedAsyncAccumulator` also
keeps each batch within a total weight.

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator


async def double_all(items: Sequence[int]) -> Sequence[int | Exception]:
    return [item * 2 for item in items]  # one result per item, in order


async def main() -> None:
    async with AsyncAccumulator(
        double_all, max_batch_size=10, accumulation_interval=0.05
    ) as batcher:
        results = await asyncio.gather(*(batcher.submit(n) for n in range(25)))
    assert results == [n * 2 for n in range(25)]


asyncio.run(main())
```

## Graceful shutdown

Leaving `async with`, or calling `await controller.aclose()`, drains: new work is
refused with `ControllerClosedError`, queued jobs run and running jobs finish.
Without `graceful_shutdown_period` a drain waits for them without limit.

- `graceful_shutdown_period=25.0`, on a controller's constructor, bounds the
  wait. Jobs left after it get `JobCancelledError`.
- `aclose(mode="cancel-pending")` fails queued jobs at once. Running jobs get the
  period, or are cancelled at once when there is none.
- A `slot()` block runs in your own task, so shutdown waits for it.
- Cancelling the task that awaits a submitted job cancels that job.
- Accumulators, `DeferredRetryQueue` and `Probe` have no grace period option.

Limitful installs no signal handler and no `atexit` hook. The guide has a
[signal recipe](https://github.com/MatanelGordon/Limitful/blob/master/docs/python/v1/controller.md#shutting-down-on-a-signal).

## Also included

- `capture(awaitable)` returns `Ok` or `Err` in place of raising.
- `adaptive=` on `RateController` and `ThroughputController`, off by default.
- `subscribe` for events and `snapshot()` for counts.
- `Probe` and `ProbeScheduler` for periodic measurements.
- `limitful.sync.LoopThread` to call from synchronous code.
- `limitful.testing` with `ManualClock`, so tests need no real sleeps.

## Not in v1

- **No `ParallelWorkers`.** The
  [recipes page](https://github.com/MatanelGordon/Limitful/blob/master/docs/python/v1/parallel-workers.md)
  shows what to do instead.
- **No OpenTelemetry extra.**
- **No adaptive limits on group controllers**, dynamic or static.
- **No `map` on `GroupedRateController` or `DynamicGroupController`.** Use `wrap`
  with `group_by` and a `TaskGroup`.
- **No limit shared across processes through a controller.**
  `InMemorySynchronization` and the `limitful.redis` providers exist, but no
  controller enforces a limit through them yet. See the
  [changelog](https://github.com/MatanelGordon/Limitful/blob/master/python/main/CHANGELOG.md)
  for the current status. The Redis providers coordinate concurrency only; they
  reject throughput (rate) claims.
- **No persistence.** Queued work lives in memory and is lost if the process dies.

## License

MIT
