"""Cancelling or closing at every loop tick of a hand-over between two layers.

A fixed, small walk: each case moves the cancellation one tick later than the last.
"""

import asyncio
import sys

import pytest
from _accumulator_helpers import Batch
from _core_helpers import Bench, clean_loop  # noqa: F401

from limitful import (
    AsyncAccumulator,
    ControllerClosedError,
    JobCancelledError,
    RateController,
    SlidingWindow,
    ThroughputController,
)
from limitful.testing import ManualClock, settle

TICKS = range(16)
FACTORIES = ["lazy", "eager"] if sys.version_info >= (3, 12) else ["lazy"]


def _use(factory: str) -> None:
    if sys.version_info >= (3, 12) and factory == "eager":
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)


async def _ticks(count: int) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


# QA-017: whichever tick it lands on, the caller is cancelled, the function is never left
# running and both layers end empty. A cancellation takes a tick per layer to travel down, so
# the function may still start while it is on its way (QA-018 is open); it is then cancelled.
@pytest.mark.parametrize("factory", FACTORIES)
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_during_a_hand_over(ticks: int, factory: str, clock: ManualClock) -> None:
    _use(factory)
    bench = Bench()
    async with (
        RateController(1, clock=clock, name="inner") as inner,
        ThroughputController(5, 10, strategy=SlidingWindow(), clock=clock) as outer,
    ):
        first = asyncio.create_task(outer.run(inner.run, bench.job, "a"))
        second = asyncio.create_task(outer.run(inner.run, bench.job, "b"))
        await settle()
        bench.release("a")
        await _ticks(ticks)
        second.cancel()
        await settle()
        assert second.cancelled()
        assert ("b" in bench.cancelled) is ("b" in bench.started)
        assert bench.running == 0
        assert await first == "a"
        for layer in (inner.snapshot(), outer.snapshot()):
            assert (layer.in_flight, layer.queued) == (0, 0)


# LC-002: the same walk for the outer layer's cancel-pending.
@pytest.mark.parametrize("factory", FACTORIES)
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_pending_during_a_hand_over(
    ticks: int, factory: str, clock: ManualClock
) -> None:
    _use(factory)
    bench = Bench()
    async with RateController(1, clock=clock, name="inner") as inner:
        outer = ThroughputController(5, 10, strategy=SlidingWindow(), clock=clock)
        first = asyncio.create_task(outer.run(inner.run, bench.job, "a"))
        second = asyncio.create_task(outer.run(inner.run, bench.job, "b"))
        await settle()
        bench.release("a")
        await _ticks(ticks)
        await outer.aclose(mode="cancel-pending")
        outcomes = await asyncio.gather(first, second, return_exceptions=True)
        assert all(o in ("a", "b") or isinstance(o, JobCancelledError) for o in outcomes)
        await settle()
        assert (inner.snapshot().in_flight, inner.snapshot().queued) == (0, 0)
        assert bench.running == 0


# AA-025, QA-009: cancelling every item while their batch moves into the controller either
# keeps the batch function uncalled or lets the started call finish.
@pytest.mark.parametrize("factory", FACTORIES)
@pytest.mark.parametrize("ticks", TICKS)
async def test_item_cancellation_while_a_batch_reaches_the_controller(
    ticks: int, factory: str, clock: ManualClock
) -> None:
    _use(factory)
    batch, bench = Batch(gated=True), Bench()
    async with (
        RateController(1, clock=clock) as rate,
        AsyncAccumulator(
            batch, max_batch_size=2, accumulation_interval=1, controller=rate, clock=clock
        ) as acc,
    ):
        holder = asyncio.create_task(rate.run(bench.job, "holder"))
        await settle()
        items = [asyncio.create_task(acc.submit(item)) for item in "ab"]
        await settle()
        bench.release("holder")
        await _ticks(ticks)
        called = bool(batch.calls)
        for item in items:
            item.cancel()
        await settle()
        assert all(item.cancelled() for item in items)
        assert bool(batch.calls) is called
        assert batch.cancelled == 0
        await batch.open()
        await holder
        assert (rate.snapshot().in_flight, rate.snapshot().queued) == (0, 0)


# LC-004: closing the callee at every tick gives each outer caller one announced outcome.
@pytest.mark.parametrize("ticks", TICKS)
async def test_closing_the_inner_layer_during_a_hand_over(ticks: int, clock: ManualClock) -> None:
    bench = Bench()
    async with ThroughputController(5, 10, strategy=SlidingWindow(), clock=clock) as outer:
        inner = RateController(1, clock=clock, name="inner")
        first = asyncio.create_task(outer.run(inner.run, bench.job, "a"))
        await _ticks(ticks)
        closing = asyncio.create_task(inner.aclose())
        bench.release_all()
        (outcome,) = await asyncio.gather(first, return_exceptions=True)
        assert outcome == "a" or isinstance(outcome, ControllerClosedError)
        assert (outcome == "a") is (bench.started == ["a"])
        await closing
