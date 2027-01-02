# ParallelWorkers — not exposed in Python

Python v1 does not ship `ParallelWorkers`
([D-260](../../decisions.md#d-260-python-v1-does-not-ship-parallelworkers),
[PY-017](./decisions.md#py-017-is-parallelworkers-exposed)); this page is the
recipes that take its place. The utility models
a recurring function running across a sampled number of *parallel* workers. On
one asyncio event loop, tasks overlap their waiting but never run Python code at
the same time, so a class named "parallel workers" would promise something the
runtime does not give. Python already has precise tools for each real need.

## What to use instead

| You need | Use |
| --- | --- |
| Bound concurrent async calls | [`RateController`](./rate-controller.md) |
| A fixed number of recurring loops (queue pollers, consumers) | `asyncio.TaskGroup` |
| A poller count that follows the backlog | The `ScaledWorkers` class below |
| CPU-bound work in parallel | `ProcessPoolExecutor`, or `InterpreterPoolExecutor` on 3.14, behind a `RateController` |
| A value refreshed in the background | [`Probe`](./probe.md) |
| Batching many small requests | [`AsyncAccumulator`](./async-accumulator.md) |
| More capacity across machines | Your platform's autoscaler, fed by Limitful's [metrics](./observability.md) |

### A fixed set of pollers

The `SIGTERM` handler here is the application's own ([Shutting down on a signal](./controller.md#shutting-down-on-a-signal)).

```python
import asyncio
import signal

import httpx


async def handle(message: dict[str, str]) -> None:
    await asyncio.sleep(0)  # process one order message


async def poll_orders(http: httpx.AsyncClient, worker: int, stop: asyncio.Event) -> None:
    while not stop.is_set():  # finish the current batch, then stop (never cancelled mid-task)
        try:
            response = await http.post("/orders/receive", json={"max": 10, "wait_seconds": 20})
            response.raise_for_status()
            messages: list[dict[str, str]] = response.json()["messages"]
        except httpx.HTTPError as exc:  # isolate failures: report and keep looping
            print(f"worker {worker}: receive failed: {exc!r}")
            await asyncio.sleep(1.0)
            continue
        for message in messages:
            try:
                await handle(message)
            except Exception as exc:  # one bad message never ends the worker (INV-12)
                print(f"worker {worker}: message {message.get('id')} failed: {exc!r}")


async def main() -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with (
        httpx.AsyncClient(base_url="https://queue.example.com", timeout=30.0) as http,
        asyncio.TaskGroup() as workers,
    ):
        for worker in range(8):
            workers.create_task(poll_orders(http, worker, stop))


if __name__ == "__main__":
    asyncio.run(main())
```

Each worker catches its own failures. An exception that escapes a task in a
`TaskGroup` cancels every sibling, which is the opposite of what a worker pool
wants.

### A poller count that follows the backlog

This is what `ParallelWorkers` adds over a `TaskGroup`: a sampled target,
clamped to `[min_workers, max_workers]`, changed by at most one worker per
sample, and retiring (never cancelling) workers when scaling down. It is the
part that is easy to get subtly wrong, so here it is as one small class you own.

`ScaledWorkers` takes these arguments. All but `clock` are required; there are
no library defaults because this is your code, not Limitful's.

| Argument | Meaning |
| --- | --- |
| `step` | One unit of work, called in a loop by each worker. It must finish in bounded time (a long-poll with a timeout), because a retiring worker waits for it |
| `sample` | Returns the desired worker count; a failed sample holds the current count (D-183) |
| `min_workers`, `max_workers` | Hard bounds, `1 <= min_workers <= max_workers`. `max_workers` is explicit and finite (D-173) |
| `sample_every` | Seconds between samples |
| `on_error` | Receives every exception from `step` or `sample`; the worker keeps looping |
| `clock` | A `limitful.Clock`, so a test can drive sampling with `ManualClock`. Default: the loop's clock |

```python
import asyncio
import signal
from collections.abc import Awaitable, Callable
from functools import partial

import httpx

from limitful import Clock


class LoopClock:
    def now(self) -> float:
        return asyncio.get_running_loop().time()

    async def sleep_until(self, deadline: float, /) -> None:
        await asyncio.sleep(max(0.0, deadline - self.now()))


class ScaledWorkers:
    """Call `step()` in a loop from between `min_workers` and `max_workers` tasks."""

    def __init__(
        self,
        step: Callable[[], Awaitable[None]],
        *,
        sample: Callable[[], Awaitable[int]],
        min_workers: int,
        max_workers: int,
        sample_every: float,
        on_error: Callable[[Exception], None],
        clock: Clock | None = None,
    ) -> None:
        if not 1 <= min_workers <= max_workers:
            raise ValueError("need 1 <= min_workers <= max_workers")
        if sample_every <= 0:
            raise ValueError("sample_every must be positive")
        self._step = step
        self._sample = sample
        self._min_workers = min_workers
        self._max_workers = max_workers
        self._sample_every = sample_every
        self._on_error = on_error
        self._clock = clock if clock is not None else LoopClock()
        # Every worker task with its retire flag, kept until the task has really exited.
        self._workers: list[tuple[asyncio.Task[None], asyncio.Event]] = []

    async def run(self, stop: asyncio.Event) -> None:
        """Run until `stop` is set; then every worker finishes its current step and exits."""
        async with asyncio.TaskGroup() as group:
            for _ in range(self._min_workers):
                self._start(group)
            while not stop.is_set():
                await self._resize(group)
                await self._sleep_unless_stopped(stop)
            for _, retire in self._workers:
                retire.set()

    async def _resize(self, group: asyncio.TaskGroup) -> None:
        self._workers = [w for w in self._workers if not w[0].done()]  # reap exited workers
        active = [w for w in self._workers if not w[1].is_set()]
        if len(active) < len(self._workers):
            return  # a retiring worker is still finishing: skip this sample (D-171)
        try:
            sampled = await self._sample()
        except Exception as exc:  # a failed sample holds the current count (D-183)
            self._on_error(exc)
            return
        target = min(self._max_workers, max(self._min_workers, sampled))
        if target > len(active):
            self._start(group)  # one change per sample (D-021)
        elif target < len(active):
            active[-1][1].set()  # graceful: it finishes its current step, then exits

    def _start(self, group: asyncio.TaskGroup) -> None:
        retire = asyncio.Event()
        task = group.create_task(self._loop(retire))  # always a fresh worker (INV-8)
        self._workers.append((task, retire))

    async def _loop(self, retire: asyncio.Event) -> None:
        while not retire.is_set():
            try:
                await self._step()
            except Exception as exc:  # one failed step never ends the worker (INV-12)
                self._on_error(exc)

    async def _sleep_unless_stopped(self, stop: asyncio.Event) -> None:
        deadline = self._clock.now() + self._sample_every
        sleeper = asyncio.ensure_future(self._clock.sleep_until(deadline))
        stopper = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({sleeper, stopper}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            sleeper.cancel()
            stopper.cancel()


async def receive_and_handle(http: httpx.AsyncClient) -> None:
    response = await http.post("/orders/receive", json={"max": 10, "wait_seconds": 20})
    response.raise_for_status()
    for message in response.json()["messages"]:
        print("handled", message["id"])


async def desired_workers(http: httpx.AsyncClient) -> int:
    response = await http.get("/orders/attributes")
    response.raise_for_status()
    return int(response.json()["approximate_messages"]) // 100  # one worker per 100 messages


async def main() -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with httpx.AsyncClient(base_url="https://queue.example.com", timeout=30.0) as http:
        workers = ScaledWorkers(
            partial(receive_and_handle, http),
            sample=partial(desired_workers, http),
            min_workers=1,
            max_workers=16,
            sample_every=5.0,
            on_error=lambda exc: print("worker error:", repr(exc)),
        )
        await workers.run(stop)


if __name__ == "__main__":
    asyncio.run(main())
```

For the other signals, and Windows, see
[Shutting down on a signal](./controller.md#shutting-down-on-a-signal).

Why each line is there:

- A retiring worker stays in `_workers` until its task has **actually exited**,
  and no sample is taken while one is retiring (D-171). Popping it on
  retirement instead would let targets `2 → 1 → 2` start a third worker while
  the retiree still runs its step, exceeding `max_workers`.
- Every exception from `step` is caught inside the worker loop, so one failure
  never cancels the sibling workers through the `TaskGroup`.
- Shutdown retires everyone and the `TaskGroup` waits for each to finish its
  current step. A retiree is never cancelled mid-step.

A deterministic test of the scale-down transition, with blocked steps and a
`ManualClock`. It imports the class above from your module, so it is not a
standalone listing:

<!-- dx: fragment -->
```python
import asyncio

from limitful.testing import ManualClock, settle

from scaled_workers import ScaledWorkers  # the module above, in your project


async def test_scaling_never_exceeds_max_workers_while_a_worker_retires() -> None:
    clock = ManualClock()
    targets = iter([2, 1, 2])
    gate = asyncio.Event()
    stop = asyncio.Event()
    busy = peak = 0

    async def handle_message() -> None:
        nonlocal busy, peak
        busy += 1
        peak = max(peak, busy)
        try:
            await gate.wait()  # every message blocks until the test lets it finish
        finally:
            busy -= 1

    async def backlog() -> int:
        return next(targets, 2)

    workers = ScaledWorkers(
        handle_message,
        sample=backlog,
        min_workers=1,
        max_workers=2,
        sample_every=1.0,
        on_error=print,
        clock=clock,
    )
    runner = asyncio.create_task(workers.run(stop))
    try:
        await settle()  # sample 1 -> target 2: a second worker starts
        assert busy == 2
        await clock.advance(1.0)  # sample 2 -> target 1: one worker retires, still busy
        await clock.advance(1.0)  # the retiree is busy: no sample, so no third worker
        await clock.advance(1.0)
        assert peak == 2
    finally:
        stop.set()  # retire everyone first, then let the blocked messages finish
        await settle()
        gate.set()
        await runner
    assert peak == 2 and busy == 0  # never more than max_workers, shutdown included
```

Invariants you now own, which `ParallelWorkers` would have enforced:

- **Bounded:** `max_workers` is explicit and finite (D-173); never infer it from
  CPU count. Retiring workers count toward it until they exit.
- **Graceful drain:** stop a worker by signalling it, never by cancelling it
  mid-item (D-022).
- **No revival:** replace a finished worker with a new task (INV-8).
- **Failure isolation:** a failing item must not end the loop (INV-12, D-176).
- **Sampling:** a failed sample holds the count, samples never overlap, and no
  sample is taken while a resize is still settling (D-183, D-171). Bound a
  sampler that can hang with `asyncio.timeout` inside `sample`.

### CPU-bound work, bounded

```python
import asyncio
import hashlib
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from limitful import RateController


def checksum(path: str) -> str:  # runs in another process
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


async def main() -> None:
    loop = asyncio.get_running_loop()
    files = [str(path) for path in Path("archive").glob("*.tar")]
    with ProcessPoolExecutor(max_workers=4) as pool:
        async with RateController(4, max_queued=len(files) or 1) as cpu:

            async def hash_file(path: str) -> str:
                return await loop.run_in_executor(pool, checksum, path)

            async with cpu.map(hash_file, files) as digests:
                async for digest in digests:
                    print(digest)


if __name__ == "__main__":
    asyncio.run(main())
```

The pool owns processes and parallelism; the controller bounds admission into
it, so a large input never builds an unbounded executor queue.

## Why

- The utility's promise is genuinely parallel scheduled execution. asyncio
  tasks give concurrency, not parallelism; TypeScript omits it for the same
  reason ([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
- Go keeps `ParallelWorkers` because goroutines really do run in parallel over
  OS threads. A Python `ParallelWorkers` on one event loop would carry the same
  name and a weaker promise
  ([PY-017](./decisions.md#py-017-is-parallelworkers-exposed)). Rust omits it as
  well, for its own reasons
  ([D-245](../../decisions.md#d-245-rust-v1-ships-a-smaller-set-of-utilities)).
- Real parallelism in Python (processes, subinterpreters, free-threading)
  needs its own environment and transport design: pickling, process lifetimes,
  shared-nothing state. That is a separate future decision, not a renaming.
- `RateController` needs no worker-count sampler on one event loop: a worker
  count below the ceiling is only a lower ceiling, which an
  [adaptive policy](./adaptive-capacity-policy.md) can express.
- `AsyncAccumulator` and `Probe` use private scheduling, as in TypeScript. The
  `PW-*` test cases do not apply to the Python binding.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| `ParallelWorkers` | Omitted | Exposed: recurring function, sampled count | Omitted (Go keeps it: its workers run in parallel) | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed), D-260 |
| CPU parallelism | Piscina worker pool | Threads | Process or interpreter pool executors | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) |
| Recurring loops | Promises | `ParallelWorkers` | `TaskGroup` | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) |
| Worker-count sampler on `RateController` | None | Yes | None | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) |
