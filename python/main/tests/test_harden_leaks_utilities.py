"""Accumulators, the deferred retry queue, probes and retry: many lives, nothing left."""

import asyncio
import gc
import weakref
from collections.abc import Sequence
from typing import Literal

import pytest
from _harden_leaks_helpers import Payload, alive, assert_quiet, census, grown

from limitful import (
    AsyncAccumulator,
    DeferredRetryQueue,
    Probe,
    ProbeScheduler,
    RateController,
    WeightedAsyncAccumulator,
    capture,
    retry,
)
from limitful.testing import ManualClock, settle

Close = Literal["drain", "cancel-pending", "escalate", "abandoned-aclose"]
CLOSES: tuple[Close, ...] = ("drain", "cancel-pending", "escalate", "abandoned-aclose")


async def _close(
    resource: "AsyncAccumulator[Payload, Payload] | DeferredRetryQueue[Payload]",
    how: Close,
    clock: ManualClock,
    gate: asyncio.Event,
) -> None:
    mode: Literal["drain", "cancel-pending"] = (
        "cancel-pending" if how == "cancel-pending" else "drain"
    )
    closing = asyncio.create_task(resource.aclose(mode=mode))
    await settle()
    if how == "abandoned-aclose":
        closing.cancel()
        await settle()
        closing = asyncio.create_task(resource.aclose())
    if how == "escalate":
        closing = asyncio.create_task(resource.aclose(mode="cancel-pending"))
    await clock.advance(1)
    gate.set()
    for _ in range(100):
        await settle()
        if closing.done():
            break
        await clock.advance(1)
    await closing


async def _accumulator_life(how: Close, *, weighted: bool) -> "list[weakref.ref[object]]":
    clock = ManualClock()
    gate = asyncio.Event()
    limiter = RateController(1, clock=clock)

    async def handle(items: Sequence[Payload]) -> list[Payload | Exception]:
        await gate.wait()
        return [ValueError("one"), *items[1:]]

    async def compensate(_: object) -> None:
        raise RuntimeError("undo failed")

    accumulator: AsyncAccumulator[Payload, Payload]
    if weighted:
        accumulator = WeightedAsyncAccumulator(
            handle,
            weight=lambda _: 2,
            max_batch_weight=4,
            over_max="reject",
            accumulation_interval=1,
            max_queued=4,
            queue_wait_timeout=20,
            item_execution_timeout=10,
            compensate=compensate,
            controller=limiter,
            clock=clock,
        )
    else:
        accumulator = AsyncAccumulator(
            handle,
            max_batch_size=2,
            accumulation_interval=1,
            max_queued=4,
            max_concurrent_batches=2,
            batch_execution_timeout=10,
            compensate=compensate,
            clock=clock,
        )
    unheard: list[object] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _loop, context: unheard.append(context["message"])
    )
    events: list[str] = []
    accumulator.subscribe(lambda event: events.append(type(event).__name__))
    payloads = [Payload() for _ in range(12)]
    calls = [asyncio.create_task(capture(accumulator.submit(item))) for item in payloads]
    await settle()
    flushing = asyncio.create_task(accumulator.flush())
    await settle()
    calls[0].cancel()
    calls[5].cancel()
    await clock.advance(2)
    await _close(accumulator, how, clock, gate)
    await _close(accumulator, "drain", clock, gate)
    await asyncio.gather(*calls, return_exceptions=True)
    await asyncio.gather(flushing, return_exceptions=True)
    await limiter.aclose()
    calls.clear()
    await assert_quiet(clock)
    asyncio.get_running_loop().set_exception_handler(None)
    refs: list[weakref.ref[object]] = [weakref.ref(accumulator), weakref.ref(limiter)]
    refs.extend(weakref.ref(item) for item in payloads)
    return refs


@pytest.mark.parametrize("weighted", [False, True])
@pytest.mark.parametrize("how", CLOSES)
async def test_a_closed_accumulator_is_collectable(how: Close, weighted: bool) -> None:
    refs: list[weakref.ref[object]] = []
    for _ in range(3):
        refs += await _accumulator_life(how, weighted=weighted)

    assert alive(refs) == []


async def _queue_life(how: Close) -> "list[weakref.ref[object]]":
    clock = ManualClock()
    gate = asyncio.Event()

    async def send(item: Payload) -> None:
        await gate.wait()
        raise ValueError("later")

    queue: DeferredRetryQueue[Payload] = DeferredRetryQueue(
        send, policy=retry(attempts=3, delay=2, clock=clock)
    )
    queue.subscribe(lambda _: None)
    payloads = [Payload() for _ in range(6)]
    for item in payloads:
        await queue.submit(item)
    await settle()
    if how != "escalate":
        gate.set()
        await clock.advance(1)  # now waiting between two attempts
    await _close(queue, how, clock, gate)
    await assert_quiet(clock)
    refs: list[weakref.ref[object]] = [weakref.ref(queue)]
    refs.extend(weakref.ref(item) for item in payloads)
    return refs


@pytest.mark.parametrize("how", CLOSES)
async def test_a_closed_deferred_retry_queue_is_collectable(how: Close) -> None:
    refs: list[weakref.ref[object]] = []
    for _ in range(3):
        refs += await _queue_life(how)

    assert alive(refs) == []


async def _probe_life(how: str) -> "list[weakref.ref[object]]":
    clock = ManualClock()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    gate = asyncio.Event()
    calls = 0

    async def read() -> int:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise ValueError("read failed")
        if calls == 3:
            await gate.wait()
        return calls

    probes = [
        Probe(read, every=1, refresh_timeout=5, scheduler=scheduler, name=f"p{n}") for n in range(3)
    ]
    for probe in probes:
        probe.subscribe(lambda _: None)
        await probe.__aenter__()
    await clock.advance(1)
    waiting = [asyncio.create_task(probe.refresh()) for probe in probes]
    await settle()
    waiting[1].cancel()
    if how == "scheduler":
        closing = asyncio.create_task(scheduler.aclose())
    else:
        for probe in probes:
            await probe.aclose(mode="cancel-pending")
        closing = asyncio.create_task(scheduler.aclose())
    await settle()
    await closing
    await asyncio.gather(*waiting, return_exceptions=True)
    refs: list[weakref.ref[object]] = [weakref.ref(probe) for probe in probes]
    refs.append(weakref.ref(scheduler))
    waiting.clear()
    await assert_quiet(clock)
    return refs


@pytest.mark.parametrize("how", ["scheduler", "probes-first"])
async def test_closed_probes_and_their_scheduler_are_collectable(how: str) -> None:
    refs: list[weakref.ref[object]] = []
    for _ in range(5):
        refs += await _probe_life(how)

    assert alive(refs) == []


async def test_a_retried_function_and_its_arguments_are_not_kept_by_the_policy() -> None:
    clock = ManualClock()
    policy = retry(attempts=2, delay=1, clock=clock)
    refs: list[weakref.ref[object]] = []

    for number in range(20):
        payload = Payload()

        async def use(item: Payload, fail: bool = number % 2 == 0) -> None:
            if fail:
                raise ValueError("no")

        wrapped = policy(use)
        call = asyncio.create_task(capture(wrapped(payload)))
        await settle()
        if number % 4 == 0:
            call.cancel()
        await clock.advance(2)
        await asyncio.gather(call, return_exceptions=True)
        refs += [weakref.ref(payload), weakref.ref(wrapped)]
        del payload, wrapped, call, use

    await assert_quiet(clock)
    assert alive(refs) == []


async def test_many_lives_leave_no_more_objects_than_one() -> None:
    async def lives() -> None:
        for how in CLOSES:
            await _accumulator_life(how, weighted=False)
            await _accumulator_life(how, weighted=True)
            await _queue_life(how)
        await _probe_life("scheduler")
        await _probe_life("probes-first")

    await lives()
    before = census()
    for _ in range(3):
        await lives()

    assert grown(before, census()) == {}


async def test_idle_utilities_dropped_without_closing_are_collectable() -> None:
    """Nothing is pending in them, so nothing of the loop may hold them."""

    async def use() -> "list[weakref.ref[object]]":
        clock = ManualClock()

        async def handle(items: Sequence[int]) -> Sequence[int | Exception]:
            return list(items)

        async def send(item: int) -> None:
            return None

        accumulator: AsyncAccumulator[int, int] = AsyncAccumulator(
            handle,
            max_batch_size=2,
            accumulation_interval=1,
            queue_wait_timeout=5,
            batch_execution_timeout=5,
            clock=clock,
        )
        queue: DeferredRetryQueue[int] = DeferredRetryQueue(send, policy=retry(clock=clock))
        probe = Probe(lambda: send(1), every=1, clock=clock)
        call = asyncio.create_task(accumulator.submit(1))
        await clock.advance(2)
        await call
        await queue.submit(1)
        await probe.refresh()
        await assert_quiet(clock)
        return [weakref.ref(accumulator), weakref.ref(queue), weakref.ref(probe)]

    refs = await use()
    await settle()
    gc.collect()

    assert alive(refs) == []
