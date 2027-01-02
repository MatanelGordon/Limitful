"""`map`: bounded, lazy fan-out with results in input order."""

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from contextlib import AbstractAsyncContextManager

import pytest
from _core_helpers import Bench, clean_loop, finished  # noqa: F401
from _surface_helpers import (
    TICKS,
    Source,
    assert_nothing_left,
    close_within_one_settle,
    double,
    task_factory,  # noqa: F401
    ticks,
)

from limitful import (
    ControllerClosedError,
    Err,
    JobStarted,
    Ok,
    RateController,
    TaskFailedError,
    TimedOutError,
    Wait,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _collect(
    controller: RateController, items: list[int], max_pending: int | None = None
) -> list[int]:
    async with controller.map(double, items, max_pending=max_pending) as results:
        return [result async for result in results]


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


def _occupancy(controller: RateController) -> int:
    snapshot = controller.snapshot()
    return snapshot.in_flight + snapshot.queued + snapshot.waiting_for_queue


async def test_results_come_in_input_order(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(3, clock=clock)
    names = ["a", "b", "c"]
    seen: list[str] = []

    async def consume() -> None:
        async with controller.map(bench.job, names) as results:
            async for result in results:
                seen.append(result)

    consumer = asyncio.create_task(consume())
    await settle()
    bench.release("c", "b")
    await settle()
    assert seen == []
    bench.release("a")
    await consumer

    assert seen == names
    await assert_nothing_left(controller, clock)


async def test_max_pending_defaults_to_the_concurrency(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(3, clock=clock)
    names = [str(number) for number in range(10)]
    seen: list[str] = []

    async def consume() -> None:
        async with controller.map(bench.job, names) as results:
            async for result in results:
                seen.append(result)

    consumer = asyncio.create_task(consume())
    await settle()
    assert (bench.running, _occupancy(controller)) == (3, 3)
    bench.release_all()
    await consumer

    assert seen == names
    assert bench.peak == 3
    await assert_nothing_left(controller, clock)


async def test_the_input_is_pulled_only_as_results_are_taken(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)
    source = Source(100)

    async with controller.map(double, source, max_pending=4) as results:
        assert source.pulled == 4
        await settle()
        # Finished but not yet taken still counts, so a slow consumer stops the feed.
        assert source.pulled == 4
        assert await anext(results) == 0
        assert source.pulled == 5
        assert await anext(results) == 2
        assert source.pulled == 6

    await assert_nothing_left(controller, clock)


async def test_max_pending_may_fill_the_queue_and_no_more(clock: ManualClock) -> None:
    controller = RateController(2, max_queued=3, clock=clock)

    assert await _collect(controller, list(range(20)), max_pending=5) == [n * 2 for n in range(20)]
    assert controller.snapshot().totals.rejected == 0

    with pytest.raises(ValueError, match="max_pending must be at most 5"):
        controller.map(double, [1], max_pending=6)
    for bad in (0, -1):
        with pytest.raises(ValueError, match="max_pending"):
            controller.map(double, [1], max_pending=bad)
    with pytest.raises(TypeError, match="max_pending"):
        controller.map(double, [1], max_pending=1.5)  # type: ignore[call-overload]  # not an int


async def test_bad_arguments_are_refused_when_map_is_called() -> None:
    controller = RateController(1)

    with pytest.raises(TypeError, match="not a coroutine object"):
        controller.map(double(1), [1])  # type: ignore[call-overload]  # a coroutine, not a function
    with pytest.raises(TypeError, match="takes a function"):
        controller.map(3, [1])  # type: ignore[call-overload]  # not callable
    with pytest.raises(TypeError, match="capture"):
        controller.map(double, [1], capture="yes")  # type: ignore[call-overload]  # not a bool
    with pytest.raises(TypeError, match="not iterable"):
        async with controller.map(double, 3):  # type: ignore[call-overload]  # not iterable
            pass


async def test_an_empty_input_yields_nothing(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)

    assert await _collect(controller, []) == []
    assert controller.snapshot().totals.accepted == 0


async def test_one_map_value_is_entered_once_and_not_read_after_the_block(
    clock: ManualClock,
) -> None:
    controller = RateController(2, clock=clock)
    scope = controller.map(double, [1, 2, 3])

    async with scope as results:
        assert await anext(results) == 2
        with pytest.raises(RuntimeError, match="only once"):
            async with scope:
                pass
    with pytest.raises(RuntimeError, match="only once"):
        async with scope:
            pass
    with pytest.raises(RuntimeError, match="left"):
        await anext(results)
    await assert_nothing_left(controller, clock)


async def test_an_exhausted_map_stays_exhausted(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)

    async with controller.map(double, [1]) as results:
        assert await anext(results) == 2
        for _ in range(2):
            with pytest.raises(StopAsyncIteration):
                await anext(results)
    with pytest.raises(StopAsyncIteration):
        await anext(results)


async def test_two_consumers_of_one_map_are_refused(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)

    async with controller.map(bench.job, ["a"]) as results:
        first = asyncio.ensure_future(anext(results))
        await settle()
        with pytest.raises(RuntimeError, match="already"):
            await anext(results)
        bench.release("a")
        assert await first == "a"


async def test_cancelling_one_wait_for_a_result_keeps_the_map_usable(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)

    async with controller.map(bench.job, ["a", "b"]) as results:
        waiting = asyncio.ensure_future(anext(results))
        await settle()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        bench.release("a", "b")
        assert await anext(results) == "a"
        assert await anext(results) == "b"
    assert bench.cancelled == []
    await assert_nothing_left(controller, clock)


async def test_current_job_inside_the_mapped_function(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock, name="fan")

    async def who(item: int) -> tuple[str, str] | None:
        job = current_job()
        return None if job is None else (job.controller, job.task_name)

    async with controller.map(who, [1]) as results:
        assert [result async for result in results] == [("fan", "who")]


# -- failures -----------------------------------------------------------------


async def test_the_first_failure_is_raised_at_its_position_and_stops_the_rest(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(3, clock=clock)
    controller.subscribe(recorder)
    failure = ValueError("third")
    seen: list[str] = []
    source = Source(50)

    async def job(item: int) -> str:
        if item == 2:
            raise failure
        return await bench.job(str(item))

    async def consume() -> None:
        async with controller.map(job, source, max_pending=5) as results:
            async for result in results:
                seen.append(result)

    consumer = asyncio.create_task(consume())
    await settle()
    assert not consumer.done()  # the failure waits for the results ahead of it
    pulled = source.pulled
    bench.release("0")
    await settle()
    assert source.pulled == pulled  # nothing is fed once an item has failed
    bench.release("1")

    with pytest.raises(ValueError) as raised:
        await consumer
    assert raised.value is failure
    assert seen == ["0", "1"]
    await settle()
    assert sorted(bench.cancelled) == ["3", "4"]
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


async def test_a_raised_failure_ends_the_map_even_inside_the_block(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(2, clock=clock)

    async def job(item: int) -> str:
        if item == 0:
            raise ValueError("first")
        return await bench.job(str(item))

    async with controller.map(job, [0, 1, 2, 3]) as results:
        with pytest.raises(ValueError):
            await anext(results)
        await settle()
        assert bench.cancelled == ["1"]
        assert _occupancy(controller) == 0
        with pytest.raises(StopAsyncIteration):
            await anext(results)


async def test_capture_yields_one_outcome_per_item_and_keeps_going(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock, name="cap")

    async def job(item: int) -> int:
        if item % 2:
            raise ValueError(str(item))
        return item

    async with controller.map(job, [0, 1, 2, 3], capture=True) as outcomes:
        seen = [outcome async for outcome in outcomes]

    assert seen[0] == Ok(0)
    assert seen[2] == Ok(2)
    for index in (1, 3):
        outcome = seen[index]
        assert isinstance(outcome, Err)
        error = outcome.error
        assert isinstance(error, TaskFailedError)
        assert (error.source, str(error.cause)) == ("cap", str(index))
        assert error.job_id is not None
    await assert_nothing_left(controller, clock)


async def test_capture_reports_library_outcomes_as_they_are(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, execution_timeout=5.0, clock=clock)
    seen: list[object] = []

    async def consume() -> None:
        async with controller.map(bench.job, ["a", "b"], capture=True) as outcomes:
            async for outcome in outcomes:
                seen.append(outcome)

    consumer = asyncio.create_task(consume())
    await clock.advance(5.0)
    bench.release("b")
    await consumer

    first, second = seen
    assert isinstance(first, Err) and isinstance(first.error, TimedOutError)
    assert second == Ok("b")


async def test_a_mapped_function_that_returns_no_awaitable_is_a_programming_error(
    clock: ManualClock,
) -> None:
    controller = RateController(1, clock=clock)

    def plain(item: int) -> int:
        return item

    with pytest.raises(TypeError, match="not an awaitable"):
        async with controller.map(plain, [1], capture=True) as outcomes:  # type: ignore[call-overload]  # sync function
            await anext(outcomes)


async def test_an_error_from_the_input_is_raised_after_the_earlier_results(
    clock: ManualClock,
) -> None:
    controller = RateController(2, clock=clock)
    failure = OSError("disk")

    def items() -> Iterator[int]:
        yield 1
        yield 2
        raise failure

    seen: list[int] = []
    with pytest.raises(OSError) as raised:
        async with controller.map(double, items(), capture=False) as results:
            async for result in results:
                seen.append(result)

    assert raised.value is failure
    assert seen == [2, 4]
    async with controller.map(double, items(), capture=True) as outcomes:
        assert await anext(outcomes) == Ok(2)
        assert await anext(outcomes) == Ok(4)
        with pytest.raises(OSError):
            await anext(outcomes)
        with pytest.raises(StopAsyncIteration):
            await anext(outcomes)
    await assert_nothing_left(controller, clock)


# -- leaving early ------------------------------------------------------------


async def test_leaving_early_cancels_without_waiting_for_the_unwind(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(2, max_queued=5, clock=clock)
    source = Source(10)

    async def job(item: int) -> str:
        if item == 0:
            return "0"
        return await bench.stubborn(str(item))

    async with controller.map(job, source, max_pending=4) as results:
        assert await anext(results) == "0"
        await settle()

    # The block is over while the running jobs are still unwinding and keep their slots.
    await settle()
    assert sorted(bench.cancelled) == ["1", "2"]
    assert bench.ended == []
    snapshot = controller.snapshot()
    assert (snapshot.in_flight, snapshot.queued) == (2, 0)
    assert bench.started == ["1", "2"]
    bench.release("1", "2")
    await assert_nothing_left(controller, clock)


async def test_leaving_on_an_exception_of_the_callers_cancels_too(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)

    with pytest.raises(KeyError):
        async with controller.map(bench.job, ["a", "b"]):
            await settle()
            raise KeyError("stop")

    await settle()
    assert bench.cancelled == ["a"]
    await assert_nothing_left(controller, clock)


async def test_abandoned_waiting_submissions_leave_the_waiting_room(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=5), clock=clock)
    others = [asyncio.create_task(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()

    async with controller.map(double, [1, 2]):
        assert controller.snapshot().waiting_for_queue == 1

    assert controller.snapshot().waiting_for_queue == 0
    bench.release("x", "y")
    await asyncio.gather(*others)
    await assert_nothing_left(controller, clock)


@pytest.mark.parametrize("delay", TICKS)
@pytest.mark.parametrize("keep_going", [False, True], ids=["raise", "capture"])
@pytest.mark.usefixtures("task_factory")
async def test_cancelling_the_consumer_at_any_tick_leaks_nothing(
    delay: int, keep_going: bool
) -> None:
    clock = ManualClock()
    controller = RateController(2, max_queued=2, execution_timeout=60.0, clock=clock)
    seen: list[object] = []

    async def job(item: int) -> int:
        for _ in range(item % 3):
            await asyncio.sleep(0)
        return item

    async def consume() -> None:
        async with _scope(
            controller, job, range(8), max_pending=4, keep_going=keep_going
        ) as results:
            async for result in results:
                seen.append(result)
                await asyncio.sleep(0)

    consumer = asyncio.create_task(consume())
    await ticks(delay)
    consumer.cancel()
    await settle()

    assert consumer.done()
    assert consumer.cancelled() or len(seen) == 8
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


# -- shutdown -----------------------------------------------------------------


async def test_a_drain_runs_what_was_submitted_and_refuses_the_rest(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    names = ["a", "b", "c", "d"]
    seen: list[object] = []

    async def consume() -> None:
        async with controller.map(bench.job, names, max_pending=2, capture=True) as outcomes:
            async for outcome in outcomes:
                seen.append(outcome)

    consumer = asyncio.create_task(consume())
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()
    bench.release("a", "b")
    await asyncio.gather(consumer, closing)

    assert seen[:2] == [Ok("a"), Ok("b")]
    # "d" is never pulled: one refusal ends the feed.
    assert len(seen) == 3
    assert isinstance(seen[2], Err) and isinstance(seen[2].error, ControllerClosedError)


async def test_a_map_entered_after_close_raises_at_the_first_item(
    recorder: EventRecorder,
) -> None:
    controller = RateController(1)
    controller.subscribe(recorder)
    await controller.aclose()

    async with controller.map(double, [1, 2]) as results:
        with pytest.raises(ControllerClosedError):
            await anext(results)

    assert recorder.of_type(JobStarted) == []
    assert finished(recorder.events) == []


async def test_the_whole_map_can_be_captured_as_one_outcome(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)

    async def job(item: int) -> int:
        raise ValueError(str(item))

    async def consume() -> None:
        async with controller.map(job, [1]) as results:
            await anext(results)

    outcome = await capture(consume())

    # A failure raised by map carries the mark of a job failure, as one from `run` does.
    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)


async def test_a_base_exception_from_the_input_cancels_what_entering_submitted(
    clock: ManualClock,
) -> None:
    class Stop(BaseException):
        pass

    controller = RateController(2, clock=clock)

    def items() -> Iterator[int]:
        yield 1
        raise Stop

    with pytest.raises(Stop):
        async with controller.map(double, items()):
            pytest.fail("entered")

    await assert_nothing_left(controller, clock)
