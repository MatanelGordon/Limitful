"""Cancel the caller after every possible number of loop ticks, for every public await.

Whatever the tick, a job has either started and spent its cost once, or never
started and spent nothing, and nothing is left behind.
"""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    CreditsSpent,
    FixedWindow,
    ManualQuota,
    SlidingWindow,
    ThroughputController,
    TokenBucket,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle

TICKS = range(10)
Strategy = FixedWindow | SlidingWindow | TokenBucket


async def _ticks(count: int) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


def _spent(recorder: EventRecorder) -> int:
    return sum(event.cost for event in recorder.of_type(CreditsSpent))


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_submission_that_starts_at_once(
    ticks: int, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with ThroughputController(2, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        call = spawn(controller.run(bench.job, "a"))
        await _ticks(ticks)
        call.cancel()
        await settle()
        assert call.cancelled()
        assert _spent(recorder) == controller.snapshot().totals.started <= 1
        assert controller.snapshot().available_credits == 2 - _spent(recorder)
        assert_nothing_left(controller, clock)


# The credit arrives while the cancellation is on its way: one of the two wins, once.
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
@pytest.mark.parametrize("ticks", range(20))
async def test_cancel_a_queued_job_as_its_credit_arrives(
    strategy: Strategy, ticks: int, clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=strategy, clock=clock) as controller:
        controller.subscribe(recorder)
        await controller.run(starts.job, "first")
        call = spawn(controller.run(starts.job, "second"))
        behind = spawn(controller.run(starts.job, "third"))
        await settle()
        moving = asyncio.create_task(clock.advance(1))
        await _ticks(ticks)
        call.cancel()
        await moving
        await clock.advance(2)
        await behind
        ran = "second" in starts.names
        assert _spent(recorder) == (3 if ran else 2)
        assert starts.times[-1] == (2.0 if ran else 1.0)
        await asyncio.gather(call, return_exceptions=True)
        await clock.advance(1)
        assert_nothing_left(controller, clock)


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_waiting_caller_as_a_place_frees(
    ticks: int, clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        1, 1.0, strategy=SlidingWindow(), max_queued=1, overflow=Wait(max_waiting=2), clock=clock
    ) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await settle()
        moving = asyncio.create_task(clock.advance(1))  # frees a place for "2"
        await _ticks(ticks)
        tasks[2].cancel()
        await moving
        await clock.advance(5)
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert [results[0], results[1], results[3]] == ["0", "1", "3"]
        assert _spent(recorder) == len(starts.log)
        assert_nothing_left(controller, clock)


# A wrapped call is the same submission.
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_wrapped_call(ticks: int, clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        wrapped = controller.wrap(starts.job)
        await wrapped("first")
        call = spawn(wrapped("second"))
        await _ticks(ticks)
        call.cancel()
        await clock.advance(20)
        assert call.cancelled() and starts.names == ["first"]
        assert_nothing_left(controller, clock)


# `update` has no await inside: it happens completely or not at all.
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_an_update(ticks: int, clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await settle()
        change = asyncio.create_task(controller.update(limit=3, max_queued=7))
        await _ticks(ticks)
        change.cancel()
        await settle()
        snapshot = controller.snapshot()
        done = snapshot.generation == 1
        assert (snapshot.limit, snapshot.max_queued) == ((3, 7) if done else (1, 1024))
        assert change.cancelled() is not done
        await clock.advance(30)
        await asyncio.gather(*tasks)
        assert_nothing_left(controller, clock)


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_quota_adjustment(ticks: int, clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        5,
        1.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=5, initial_credits=0),
        clock=clock,
    ) as controller:
        call = spawn(controller.run(starts.job, "held"))
        await settle()
        change = asyncio.create_task(controller.adjust_quota(1))
        await _ticks(ticks)
        change.cancel()
        await settle()
        assert change.cancelled() is not bool(starts.log)
        call.cancel()
        await asyncio.gather(call, change, return_exceptions=True)


# Cancelling whoever waits for the shutdown stops that wait only.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_caller_of_aclose(mode: str, ticks: int, clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock)
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
    await settle()
    closing = asyncio.create_task(
        controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
    )
    await _ticks(ticks)
    closing.cancel()
    await clock.advance(2)
    await asyncio.gather(closing, *tasks, return_exceptions=True)
    await controller.aclose()
    assert controller.snapshot().state == "closed"
    assert_nothing_left(controller, clock)


@pytest.mark.parametrize("ticks", TICKS)
async def test_cancel_a_task_inside_the_block(ticks: int, clock: ManualClock) -> None:
    starts = Starts(clock)
    controller = ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock)

    async def use() -> None:
        async with controller:
            await asyncio.gather(*(controller.run(starts.job, str(n)) for n in range(3)))

    block = asyncio.create_task(use())
    await _ticks(ticks)
    block.cancel()
    await clock.advance(5)
    with pytest.raises(asyncio.CancelledError):
        await block
    await controller.aclose()
    assert controller.snapshot().state == "closed"
    assert_nothing_left(controller, clock)
