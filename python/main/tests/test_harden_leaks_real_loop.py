"""With the default loop clock: what stays in the event loop's own timer heap.

Every deadline here is hours away and nothing waits for it; the tests only look
at what is still scheduled after the work was cancelled or finished.
"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from limitful import (
    AsyncAccumulator,
    DynamicGroupController,
    GroupConfig,
    Probe,
    RateController,
    SlidingWindow,
    ThroughputController,
)
from limitful.testing import settle

HOUR = 3600.0
# asyncio drops cancelled timers once they are over 100 and over half of its heap.
BOUND = 250


def _scheduled() -> "list[asyncio.TimerHandle]":
    return list(getattr(asyncio.get_running_loop(), "_scheduled"))  # noqa: B009


def _live() -> int:
    return sum(not handle.cancelled() for handle in _scheduled())


async def _turns() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def _noop(*_: object) -> None:
    return None


async def _cancel(task: "asyncio.Task[Any]") -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def _repeat(cycle: Callable[[], Awaitable[None]]) -> None:
    for _ in range(2000):
        await cycle()
        assert len(_scheduled()) <= BOUND
    await settle()


async def test_controller_timers_leave_the_loop_heap() -> None:
    limiter = RateController(1, queue_wait_timeout=HOUR, execution_timeout=HOUR)
    gate = asyncio.Event()

    async def cycle() -> None:
        # The first job arms the execution timeout, the second a queue wait.
        running = asyncio.create_task(limiter.run(gate.wait))
        await _turns()
        queued = asyncio.create_task(limiter.run(_noop, deadline=HOUR))
        await _turns()
        await _cancel(queued)
        await _cancel(running)
        await _turns()

    await _repeat(cycle)
    assert _live() <= 2
    await limiter.aclose()
    await settle()
    assert _live() == 0


async def test_throughput_wake_ups_leave_the_loop_heap() -> None:
    limiter = ThroughputController(1, HOUR, strategy=SlidingWindow(), queue_wait_timeout=HOUR)
    await limiter.run(_noop)

    async def cycle() -> None:
        queued = asyncio.create_task(limiter.run(_noop))
        await _turns()
        await _cancel(queued)
        await _turns()

    await _repeat(cycle)
    await limiter.aclose()
    await settle()
    assert _live() == 0


async def test_accumulator_windows_leave_the_loop_heap() -> None:
    async def handle(items: Sequence[int]) -> Sequence[int | Exception]:
        return list(items)

    accumulator: AsyncAccumulator[int, int] = AsyncAccumulator(
        handle,
        max_batch_size=10,
        accumulation_interval=HOUR,
        queue_wait_timeout=2 * HOUR,
    )

    async def cycle() -> None:
        item = asyncio.create_task(accumulator.submit(1))
        await _turns()
        await _cancel(item)
        await _turns()

    await _repeat(cycle)
    assert _live() == 0
    await accumulator.aclose()
    await settle()
    assert _live() == 0


async def test_probe_timers_leave_the_loop_heap() -> None:
    async def read() -> int:
        return 1

    async def cycle() -> None:
        async with Probe(read, every=HOUR) as probe:
            await probe.refresh()

    await _repeat(cycle)
    assert _live() == 0


async def test_dynamic_eviction_timers_leave_the_loop_heap() -> None:
    controllers = 0

    async def cycle() -> None:
        nonlocal controllers
        controllers += 1
        async with DynamicGroupController(
            configure_group=lambda _: GroupConfig.rate(1, max_queued=1),
            idle_time_to_live=HOUR,
            max_active_groups=10,
        ) as limiter:
            await limiter.run(_noop, group="a")

    await _repeat(cycle)
    assert controllers == 2000
    assert _live() == 0
