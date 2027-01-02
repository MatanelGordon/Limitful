"""A `RateController` nested under a `ThroughputController`: one paces, one bounds.

The outer job is `inner.run(...)`, so it is in flight outside while it queues inside.
"""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop  # noqa: F401

from limitful import (
    Err,
    RateController,
    SlidingWindow,
    TaskFailedError,
    ThroughputController,
    TimedOutError,
    Wait,
    capture,
)
from limitful.testing import ManualClock, settle


class Layers:
    """`starts` per 10 seconds outside, `slots` at once inside."""

    def __init__(
        self,
        clock: ManualClock,
        *,
        starts: int = 2,
        slots: int = 1,
        outer_queued: int = 10,
        inner_queued: int = 10,
        queue_wait_timeout: float | None = None,
        execution_timeout: float | None = None,
    ) -> None:
        self.bench = Bench()
        self.outer = ThroughputController(
            starts,
            10,
            strategy=SlidingWindow(),
            max_queued=outer_queued,
            overflow=Wait(max_waiting=5),
            execution_timeout=execution_timeout,
            clock=clock,
            name="outer",
        )
        self.inner = RateController(
            slots,
            max_queued=inner_queued,
            overflow=Wait(max_waiting=5),
            queue_wait_timeout=queue_wait_timeout,
            clock=clock,
            name="inner",
        )

    async def call(self, name: str) -> str:
        return await self.outer.run(self.inner.run, self.bench.job, name)

    async def submit(self, *names: str) -> list["asyncio.Task[str]"]:
        tasks = [asyncio.create_task(self.call(name)) for name in names]
        await settle()
        return tasks

    def counts(self) -> tuple[int, int, int, int]:
        """Outer in flight and queued, then inner in flight and queued."""
        outer, inner = self.outer.snapshot(), self.inner.snapshot()
        return outer.in_flight, outer.queued, inner.in_flight, inner.queued

    async def close(self) -> None:
        self.bench.release_all()
        await self.outer.aclose()
        await self.inner.aclose()


async def test_both_limits_hold_together(clock: ManualClock) -> None:
    layers = Layers(clock)
    tasks = await layers.submit("a", "b", "c")
    assert layers.bench.started == ["a"]
    assert layers.counts() == (2, 1, 1, 1)
    layers.bench.release("a")
    await settle()
    assert layers.bench.started == ["a", "b"]
    layers.bench.release("b")
    await clock.advance(9)
    assert layers.bench.started == ["a", "b"]
    await clock.advance(1)
    assert layers.bench.started == ["a", "b", "c"]
    layers.bench.release("c")
    assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    assert layers.bench.peak == 1
    await layers.close()


# QA-009, INV-7: cancelled in the outer queue, it reaches neither layer and spends nothing.
async def test_cancel_while_queued_outside(clock: ManualClock) -> None:
    layers = Layers(clock, starts=1)
    a, b = await layers.submit("a", "b")
    b.cancel()
    await settle()
    assert b.cancelled()
    assert layers.counts() == (1, 0, 1, 0)
    layers.bench.release("a")
    await a
    await clock.advance(10)
    assert layers.bench.started == ["a"]
    assert layers.outer.snapshot().available_credits == 1
    await layers.close()


# QA-009, D-248: cancelled in the inner queue, it leaves both; the spent start stays spent.
async def test_cancel_while_queued_inside(clock: ManualClock) -> None:
    layers = Layers(clock)
    a, b = await layers.submit("a", "b")
    b.cancel()
    await settle()
    assert b.cancelled()
    assert layers.counts() == (1, 0, 1, 0)
    assert layers.outer.snapshot().available_credits == 0
    layers.bench.release("a")
    await a
    assert layers.bench.started == ["a"]
    await layers.close()


# D-248: the inner slot is held until the function really ends. The outer slot is not: the
# outer job is the `inner.run` call, and a cancelled `run` returns without waiting.
async def test_cancel_while_executing_through_both(clock: ManualClock) -> None:
    layers = Layers(clock)
    job = asyncio.create_task(
        layers.outer.run(layers.inner.run, layers.bench.stubborn, "a"),
    )
    await settle()
    (b,) = await layers.submit("b")
    job.cancel()
    await settle()
    assert job.cancelled()
    assert layers.bench.cancelled == ["a"]
    assert layers.counts() == (1, 0, 1, 1)  # only b is left outside
    assert layers.bench.running == 1  # a is still unwinding
    layers.bench.release("a", "b")
    assert await b == "b"
    assert layers.counts() == (0, 0, 0, 0)
    await layers.close()


# QA-007: cancelled while waiting outside the inner queue, it never enters it.
async def test_cancel_while_waiting_for_the_inner_queue(clock: ManualClock) -> None:
    layers = Layers(clock, starts=3, inner_queued=1)
    a, b, c = await layers.submit("a", "b", "c")
    assert layers.inner.snapshot().waiting_for_queue == 1
    c.cancel()
    await settle()
    assert layers.inner.snapshot().waiting_for_queue == 0
    assert layers.counts() == (2, 0, 1, 1)
    layers.bench.release_all()
    await asyncio.gather(a, b)
    assert layers.bench.started == ["a", "b"]
    await layers.close()


# QA-007: the same outside the outer queue.
async def test_cancel_while_waiting_for_the_outer_queue(clock: ManualClock) -> None:
    layers = Layers(clock, starts=1, outer_queued=1)
    a, b, c = await layers.submit("a", "b", "c")
    assert layers.outer.snapshot().waiting_for_queue == 1
    c.cancel()
    await settle()
    assert layers.outer.snapshot().waiting_for_queue == 0
    layers.bench.release_all()
    await clock.advance(10)
    await asyncio.gather(a, b)
    assert layers.bench.started == ["a", "b"]
    await layers.close()


# QA-008, ER-004: the inner queue's timeout is, to the outer controller, its job's failure.
async def test_an_inner_queue_wait_timeout_through_the_outer(clock: ManualClock) -> None:
    layers = Layers(clock, queue_wait_timeout=5)
    (a,) = await layers.submit("a")
    plain = asyncio.create_task(layers.call("b"))
    await settle()
    await clock.advance(5)
    with pytest.raises(TimedOutError) as failed:
        await plain
    assert (failed.value.stage, failed.value.source) == ("queue-wait", "inner")
    assert layers.counts() == (1, 0, 1, 0)
    layers.bench.release("a")
    await a
    assert layers.bench.started == ["a"]
    await clock.advance(5)  # a fresh window
    (c,) = await layers.submit("c")
    captured = asyncio.create_task(capture(layers.call("d")))
    await settle()
    await clock.advance(5)
    outcome = await captured
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert isinstance(outcome.error.cause, TimedOutError)
    layers.bench.release("c")
    await c
    await layers.close()


# QA-014, INV-7: the outer execution timeout removes the job from the inner queue.
async def test_an_outer_execution_timeout_reaches_the_inner_queue(clock: ManualClock) -> None:
    layers = Layers(clock, execution_timeout=5)
    direct = asyncio.create_task(layers.inner.run(layers.bench.job, "holder"))
    await settle()
    (b,) = await layers.submit("b")
    assert layers.counts() == (1, 0, 1, 1)
    await clock.advance(5)
    with pytest.raises(TimedOutError) as failed:
        await b
    assert (failed.value.stage, failed.value.source) == ("execution", "outer")
    assert layers.counts() == (0, 0, 1, 0)
    layers.bench.release("holder")
    await direct
    assert layers.bench.started == ["holder"]
    await layers.close()


# D-248, as a consequence for two concurrency limits: an outer ceiling counts the calls into
# the inner controller, so a job that is slow to stop no longer counts against it.
async def test_an_outer_ceiling_does_not_count_a_cancelled_job_still_unwinding(
    clock: ManualClock,
) -> None:
    bench = Bench()
    async with (
        RateController(2, clock=clock, name="inner") as inner,
        RateController(1, clock=clock, name="outer") as outer,
    ):
        first = asyncio.create_task(outer.run(inner.run, bench.stubborn, "a"))
        await settle()
        second = asyncio.create_task(outer.run(inner.run, bench.job, "b"))
        await settle()
        assert bench.started == ["a"]
        first.cancel()
        await settle()
        assert (bench.started, bench.running) == (["a", "b"], 2)
        bench.release("a", "b")
        assert await second == "b"
