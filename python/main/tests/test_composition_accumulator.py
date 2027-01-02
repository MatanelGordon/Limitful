"""An accumulator borrowing a real controller, and wrapped by `retry`."""

import asyncio
from collections.abc import Sequence

import pytest
from _accumulator_helpers import Batch
from _core_helpers import clean_loop  # noqa: F401

import limitful
from limitful import (
    AsyncAccumulator,
    Compensation,
    Controller,
    JobCancelledError,
    RateController,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
)
from limitful.testing import ManualClock, settle


def _controller(kind: str, clock: ManualClock) -> RateController | ThroughputController:
    if kind == "rate":
        return RateController(1, clock=clock)
    return ThroughputController(1, 10, strategy=SlidingWindow(), clock=clock)


def _accumulator(
    batch: Batch,
    controller: Controller,
    clock: ManualClock,
    *,
    size: int = 2,
    item_execution_timeout: float | None = None,
    compensations: list[Compensation[str, str]] | None = None,
) -> AsyncAccumulator[str, str]:
    async def compensate(context: Compensation[str, str]) -> None:
        assert compensations is not None
        compensations.append(context)

    return AsyncAccumulator(
        batch,
        max_batch_size=size,
        accumulation_interval=1,
        item_execution_timeout=item_execution_timeout,
        compensate=None if compensations is None else compensate,
        controller=controller,
        clock=clock,
    )


# AA-025: cancelling one item's caller leaves the batch running under either controller.
@pytest.mark.parametrize("kind", ["rate", "throughput"])
async def test_an_item_cancellation_never_cancels_the_running_batch(
    kind: str, clock: ManualClock
) -> None:
    batch, undone = Batch(gated=True), list[Compensation[str, str]]()
    async with (
        _controller(kind, clock) as controller,
        _accumulator(batch, controller, clock, compensations=undone) as acc,
    ):
        a, b = (asyncio.create_task(acc.submit(item)) for item in "ab")
        await settle()
        a.cancel()
        await settle()
        assert a.cancelled()
        assert (batch.running, batch.cancelled) == (1, 0)
        assert controller.snapshot().in_flight == 1
        await batch.release()
        assert await b == "B"
    (context,) = undone
    assert [(item.item, item.result) for item in context.affected] == [("a", "A")]


# AA-024: neither does one item's execution timeout, even when every item has given up.
@pytest.mark.parametrize("kind", ["rate", "throughput"])
async def test_item_timeouts_never_cancel_the_running_batch(kind: str, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with (
        _controller(kind, clock) as controller,
        _accumulator(batch, controller, clock, item_execution_timeout=5) as acc,
    ):
        tasks = [asyncio.create_task(acc.submit(item)) for item in "ab"]
        await settle()
        await clock.advance(5)
        for task in tasks:
            with pytest.raises(TimedOutError):
                await task
        assert (batch.running, batch.cancelled) == (1, 0)
        assert controller.snapshot().in_flight == 1
        await batch.release()
        assert controller.snapshot().in_flight == 0


# D-188, LC-001: nested `async with` does not finish before compensation has.
async def test_disposal_awaits_compensation_before_the_controller_closes(
    clock: ManualClock,
) -> None:
    batch, release, order = Batch(gated=True), asyncio.Event(), list[str]()

    async def compensate(context: Compensation[str, str]) -> None:
        order.append("compensating")
        await release.wait()
        order.append("compensated")

    rate = RateController(1, clock=clock)

    async def use() -> None:
        async with (
            rate,
            AsyncAccumulator(
                batch,
                max_batch_size=2,
                accumulation_interval=1,
                compensate=compensate,
                controller=rate,
                clock=clock,
            ) as acc,
        ):
            a, b = (asyncio.create_task(acc.submit(item)) for item in "ab")
            await settle()
            a.cancel()
            await batch.open()
            assert await b == "B"
        order.append("closed")

    using = asyncio.create_task(use())
    await settle()
    assert order == ["compensating"]
    assert rate.snapshot().state == "running"
    release.set()
    await using
    assert order == ["compensating", "compensated", "closed"]
    assert rate.snapshot().state == "closed"


# D-188: compensation may go through the very controller that ran the batch, during disposal.
async def test_compensation_may_use_the_same_controller(clock: ManualClock) -> None:
    batch, undone = Batch(gated=True), list[str]()

    async def undo(item: str) -> None:
        undone.append(item)

    async with RateController(1, clock=clock) as rate:

        async def compensate(context: Compensation[str, str]) -> None:
            for item in context.affected:
                await rate.run(undo, item.item)

        async with AsyncAccumulator(
            batch,
            max_batch_size=2,
            accumulation_interval=1,
            compensate=compensate,
            controller=rate,
            clock=clock,
        ) as acc:
            a, b = (asyncio.create_task(acc.submit(item)) for item in "ab")
            await settle()
            a.cancel()
            closing = asyncio.create_task(acc.aclose())
            await batch.open()
            await closing
            assert await b == "B"
        assert undone == ["a"]


# LC-001, AA-018: the nested exit flushes a partial batch through the still open controller.
async def test_nested_drain_flushes_a_partial_batch(clock: ManualClock) -> None:
    batch = Batch()
    async with RateController(1, clock=clock) as rate:
        async with _accumulator(batch, rate, clock, size=5) as acc:
            job = asyncio.create_task(acc.submit("a"))
            await settle()
            assert batch.calls == []
        assert await job == "A"
    assert clock.pending_timers == 0


# LC-002: cancel-pending of the accumulator empties both layers before the controller closes.
async def test_nested_cancel_pending_leaves_the_controller_empty(clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with RateController(1, clock=clock) as rate:
        async with _accumulator(batch, rate, clock, size=1) as acc:
            tasks = [asyncio.create_task(acc.submit(item)) for item in "ab"]
            await settle()
            await acc.aclose(mode="cancel-pending")
        for task, stage in zip(tasks, ("executing", "queued"), strict=True):
            with pytest.raises(JobCancelledError) as gone:
                await task
            assert gone.value.stage == stage
        snapshot = rate.snapshot()
        assert (snapshot.in_flight, snapshot.queued) == (0, 0)
    assert (batch.calls, batch.cancelled) == ([["a"]], 1)


# D-261, INV-6: a retrying batch function keeps the controller's slot; items are not resent.
async def test_a_retrying_batch_function_holds_the_slot(clock: ManualClock) -> None:
    calls: list[list[str]] = []

    async def flaky(items: Sequence[str]) -> list[str | Exception]:
        calls.append(list(items))
        if len(calls) == 1:
            raise ConnectionError("first")
        return list(items)

    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    async with (
        RateController(1, clock=clock) as rate,
        AsyncAccumulator(
            retrying, max_batch_size=2, accumulation_interval=1, controller=rate, clock=clock
        ) as acc,
    ):
        a, b = (asyncio.create_task(acc.submit(item)) for item in "ab")
        await settle()
        a.cancel()  # a per-item signal does not end the backoff either
        await clock.advance(9)
        assert (len(calls), rate.snapshot().in_flight) == (1, 1)
        await clock.advance(1)
        assert await b == "b"
        assert calls == [["a", "b"], ["a", "b"]]


# D-015, INV-6: retry around `submit` sends a failed item again in a later batch.
async def test_an_outer_retry_resubmits_the_item_and_can_be_cancelled_in_backoff(
    clock: ManualClock,
) -> None:
    calls: list[list[str]] = []

    async def failing(items: Sequence[str]) -> list[str | Exception]:
        calls.append(list(items))
        raise ConnectionError("down")

    async with (
        RateController(1, clock=clock) as rate,
        AsyncAccumulator(
            failing, max_batch_size=2, accumulation_interval=1, controller=rate, clock=clock
        ) as acc,
    ):
        resend = limitful.retry(attempts=3, delay=10, clock=clock)(acc.submit)
        a, b = (asyncio.create_task(resend(item)) for item in "ab")
        await settle()
        assert rate.snapshot().in_flight == 0
        b.cancel()
        await clock.advance(10)
        await clock.advance(1)  # a is alone now, so its window has to end
        assert calls == [["a", "b"], ["a"]]
        a.cancel()
        await settle()
        assert a.cancelled() and b.cancelled()
        assert clock.pending_timers == 0
