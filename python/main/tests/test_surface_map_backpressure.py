"""`map` against a full queue, and around jobs that timed out but still hold a slot."""

import asyncio
import itertools
from collections.abc import AsyncGenerator, AsyncIterator, Awaitable, Callable, Iterable, Iterator
from contextlib import AbstractAsyncContextManager

import pytest
from _core_helpers import Bench, clean_loop  # noqa: F401
from _surface_helpers import Source, assert_nothing_left, double

from limitful import (
    Err,
    JobRejected,
    Ok,
    QueueFullError,
    RateController,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _scope(
    controller: RateController,
    fn: Callable[[int], Awaitable[object]],
    items: Iterable[int],
    *,
    max_pending: int,
    keep_going: bool,
) -> AbstractAsyncContextManager[AsyncIterator[object]]:
    if keep_going:
        return controller.map(fn, items, max_pending=max_pending, capture=True)
    return controller.map(fn, items, max_pending=max_pending)


# -- backpressure -------------------------------------------------------------


@pytest.mark.parametrize("keep_going", [False, True], ids=["raise", "capture"])
async def test_a_queue_filled_by_others_rejects_one_item_and_it_is_not_retried(
    keep_going: bool, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=2, clock=clock)
    controller.subscribe(recorder)
    # Another producer takes the slot and one queue place.
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    source = Source(5)
    seen: list[object] = []

    async def job(item: int) -> str:
        return str(item)

    async def consume() -> None:
        async with _scope(controller, job, source, max_pending=3, keep_going=keep_going) as results:
            async for result in results:
                seen.append(result)

    consumer = asyncio.create_task(consume())
    await settle()
    # Item 0 took the last place, item 1 was rejected, and the feed stopped there.
    assert source.pulled == 2
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["queue-full"]
    bench.release("x", "y")
    if keep_going:
        await consumer
        assert seen[0] == Ok("0")
        assert isinstance(seen[1], Err) and isinstance(seen[1].error, QueueFullError)
        assert seen[2:] == [Ok("2"), Ok("3"), Ok("4")]
    else:
        with pytest.raises(QueueFullError):
            await consumer
        assert seen == ["0"]
        assert source.pulled == 2
    await asyncio.gather(*others)
    assert len(recorder.of_type(JobRejected)) == 1
    await assert_nothing_left(controller, clock)


async def test_wait_overflow_makes_map_wait_for_room(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=5), clock=clock)
    controller.subscribe(recorder)
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    source = Source(4)
    seen: list[str] = []

    async def job(item: int) -> str:
        return str(item)

    async def consume() -> None:
        async with controller.map(job, source, max_pending=2) as results:
            async for result in results:
                seen.append(result)

    consumer = asyncio.create_task(consume())
    await settle()
    # One submission waits outside the full queue, and map adds no second one behind it.
    assert source.pulled == 1
    assert controller.snapshot().waiting_for_queue == 1
    bench.release("x", "y")
    await consumer
    await asyncio.gather(*others)

    assert seen == ["0", "1", "2", "3"]
    assert recorder.of_type(JobRejected) == []
    await assert_nothing_left(controller, clock)


async def test_the_feed_resumes_when_the_waiting_submission_starts(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=5), clock=clock)
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    source = Source(4)

    async with controller.map(lambda item: bench.job(str(item)), source, max_pending=2) as results:
        first = asyncio.ensure_future(anext(results))
        await settle()
        assert source.pulled == 1
        bench.release("x", "y")
        await settle()
        # Item 0 is running now, so the next one was fed behind it.
        assert source.pulled == 2
        bench.release("0", "1", "2", "3")
        assert await first == "0"
        assert [result async for result in results] == ["1", "2", "3"]
    await asyncio.gather(*others)
    await assert_nothing_left(controller, clock)


async def test_a_full_waiting_room_is_an_item_outcome(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock)
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y", "z")]
    await settle()

    async with controller.map(double, [1, 2], capture=True) as outcomes:
        outcome = await anext(outcomes)
        assert isinstance(outcome, Err) and isinstance(outcome.error, WaitingRoomFullError)
        bench.release("x", "y", "z")
        await settle()
        # Fed only when asked for, so a saturated queue is not hit again straight away.
        assert await anext(outcomes) == Ok(4)
    await asyncio.gather(*others)


async def test_a_timed_out_job_still_counts_until_its_work_has_ended(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, execution_timeout=1.0, clock=clock)
    controller.subscribe(recorder)
    source = Source(3)

    async def job(item: int) -> str:
        return await bench.stubborn("slow") if item == 0 else str(item)

    async with controller.map(job, source, max_pending=2, capture=True) as outcomes:
        first = asyncio.ensure_future(anext(outcomes))
        await clock.advance(1.0)
        outcome = await first
        assert isinstance(outcome, Err) and isinstance(outcome.error, TimedOutError)
        # Item 0 is still running, so feeding item 2 now would overflow map's own queue.
        assert source.pulled == 2
        bench.release("slow")
        assert [await anext(outcomes), await anext(outcomes)] == [Ok("1"), Ok("2")]

    assert recorder.of_type(JobRejected) == []
    await assert_nothing_left(controller, clock)


async def test_map_waits_for_a_timed_out_job_when_nothing_else_is_outstanding(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, execution_timeout=1.0, clock=clock)
    source = Source(2)

    async def job(item: int) -> str:
        return await bench.stubborn("slow") if item == 0 else str(item)

    async with controller.map(job, source, capture=True) as outcomes:
        await clock.advance(1.0)
        assert isinstance(await anext(outcomes), Err)
        following = asyncio.ensure_future(anext(outcomes))
        await settle()
        assert not following.done()
        assert (source.pulled, controller.snapshot().queued) == (1, 0)

        following.cancel()  # the wait for room is cancellable and loses nothing
        with pytest.raises(asyncio.CancelledError):
            await following
        following = asyncio.ensure_future(anext(outcomes))
        await settle()
        bench.release("slow")

        assert await following == Ok("1")
        with pytest.raises(StopAsyncIteration):
            await anext(outcomes)
    await assert_nothing_left(controller, clock)


async def test_a_block_left_while_waiting_for_room_says_so(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, execution_timeout=1.0, clock=clock)

    async with controller.map(bench.stubborn, ["a", "b"], capture=True) as outcomes:
        await clock.advance(1.0)
        await anext(outcomes)
        following = asyncio.ensure_future(anext(outcomes))
        await settle()

    bench.release("a")
    with pytest.raises(RuntimeError, match="left"):
        await following
    await assert_nothing_left(controller, clock)


async def test_a_block_left_while_another_task_waits_for_a_result_says_so(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)

    async with controller.map(bench.job, ["a"]) as results:
        waiting = asyncio.ensure_future(anext(results))
        await settle()

    with pytest.raises(RuntimeError, match="left while"):
        await waiting
    await assert_nothing_left(controller, clock)


async def test_an_item_that_timed_out_waiting_to_enter_stops_the_feed(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(
        1, max_queued=1, overflow=Wait(max_waiting=5), pre_admission_timeout=2.0, clock=clock
    )
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    source = Source(5)

    async with controller.map(double, source, max_pending=2) as results:
        await clock.advance(2.0)
        assert source.pulled == 1
        with pytest.raises(TimedOutError):
            await anext(results)
    bench.release("x", "y")
    await asyncio.gather(*others)
    await assert_nothing_left(controller, clock)


async def test_an_endless_input_is_never_pulled_past_the_window(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)
    pulled = 0

    def forever() -> Iterator[int]:
        nonlocal pulled
        while True:
            pulled += 1
            yield pulled

    async with controller.map(double, forever(), max_pending=3) as results:
        for taken in range(1, 50):
            assert await anext(results) == taken * 2
            assert pulled == taken + 3

    await assert_nothing_left(controller, clock)


async def test_closing_a_generator_around_a_map_cancels_what_the_map_started(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(2, clock=clock)

    async def job(item: int) -> int:
        if item:
            await bench.job(str(item))
        return item

    async def pages() -> AsyncGenerator[int, None]:
        async with controller.map(job, itertools.count(), max_pending=4) as results:
            async for result in results:
                yield result

    stream = pages()
    assert await anext(stream) == 0
    await settle()
    assert bench.running == 2
    await stream.aclose()
    await settle()

    assert sorted(bench.cancelled) == ["1", "2"]
    assert "3" not in bench.started
    await assert_nothing_left(controller, clock)


async def test_an_async_iterable_is_refused_when_map_is_called(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)

    async def numbers() -> AsyncGenerator[int, None]:
        yield 1

    with pytest.raises(TypeError, match=r"map\(\) takes an iterable, not an async"):
        controller.map(double, numbers())  # type: ignore[call-overload]  # not a sync iterable
