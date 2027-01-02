"""Caller cancellation at every stage and from every public await (D-248)."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401

from limitful import (
    JobCancelledError,
    JobStarted,
    LimitfulEvent,
    QueueFullError,
    RateController,
    TimedOutError,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle


# QA-021 (as amended by D-248): caller cancellation while running cancels the job, the
# caller hears at once, and the slot is held until the work really ends.
async def test_cancelling_a_running_caller_cancels_the_job_at_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, clock=clock) as controller:
        controller.subscribe(recorder)
        caller = spawn(controller.run(bench.stubborn, "a"))
        following = spawn(controller.run(bench.job, "b"))
        await settle()
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller  # before the job has unwound
        assert bench.cancelled == ["a"]
        assert bench.ended == []
        assert controller.snapshot().in_flight == 1  # the slot is still held
        assert bench.started == ["a"]
        assert finished(recorder.events) == []
        await clock.advance(3)
        bench.release("a")
        await settle()
        (event,) = finished(recorder.events)
        assert (event.outcome, event.duration, event.error) == ("cancelled", 3.0, None)
        assert bench.started == ["a", "b"]
        bench.release("b")
        assert await following == "b"
    assert controller.snapshot().totals.cancelled == 1
    assert bench.peak == 1


async def test_a_callers_own_timeout_stops_its_running_job(clock: ManualClock) -> None:
    bench = Bench()
    budgets: list[asyncio.Timeout] = []
    async with RateController(1, clock=clock) as controller:

        async def with_budget() -> str:
            async with asyncio.timeout(None) as budget:  # the caller's own, not ours
                budgets.append(budget)
                return await controller.run(bench.job, "a")

        call = spawn(with_budget())
        await settle()
        budgets[0].reschedule(asyncio.get_running_loop().time())  # expire it now
        with pytest.raises(TimeoutError) as info:
            await call
        assert not isinstance(info.value, TimedOutError)
        await settle()
        assert bench.cancelled == ["a"]
        assert controller.snapshot().in_flight == 0


async def test_cancelling_while_the_job_is_being_started_cancels_it_once(
    recorder: EventRecorder,
) -> None:
    bench = Bench()
    async with RateController(1) as controller:
        controller.subscribe(recorder)
        # Cancel from the JobStarted listener, in the middle of the caller's submission.
        caller = spawn(controller.run(bench.job, "a"))

        def cancel_on_start(event: LimitfulEvent) -> None:
            if isinstance(event, JobStarted):
                caller.cancel()

        controller.subscribe(cancel_on_start)
        with pytest.raises(asyncio.CancelledError):
            await caller
        await settle()
        assert bench.cancelled == ["a"]
        assert controller.snapshot().in_flight == 0
    assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]


async def test_cancelling_in_the_loop_turn_that_frees_the_slot_resolves_once(
    recorder: EventRecorder,
) -> None:
    for ticks in range(6):  # cancel at each point between release and start
        bench = Bench()
        events = EventRecorder()
        async with RateController(1) as controller:
            controller.subscribe(events)
            first = spawn(controller.run(bench.job, "a", id="a"))
            second = spawn(controller.run(bench.job, "b", id="b"))
            await settle()
            bench.release("a")
            for _ in range(ticks):
                await asyncio.sleep(0)
            second.cancel()
            bench.release("b")
            results = await asyncio.gather(first, second, return_exceptions=True)
            await settle()
            assert results[0] == "a"
            assert isinstance(results[1], asyncio.CancelledError) or results[1] == "b"
            outcomes = [event for event in finished(events.events) if event.job_id == "b"]
            assert len(outcomes) == 1
            snapshot = controller.snapshot()
            assert (snapshot.in_flight, snapshot.queued) == (0, 0)


async def test_a_cancelled_waiter_whose_place_just_opened_resolves_once() -> None:
    for ticks in range(6):
        bench = Bench()
        events = EventRecorder()
        async with RateController(1, max_queued=1, overflow=Wait(max_waiting=2)) as controller:
            controller.subscribe(events)
            tasks = [spawn(controller.run(bench.job, n, id=n)) for n in ("a", "b", "c")]
            await settle()
            bench.release("a")
            for _ in range(ticks):
                await asyncio.sleep(0)
            tasks[2].cancel()
            bench.release_all()
            await asyncio.gather(*tasks, return_exceptions=True)
            await settle()
            assert len([e for e in finished(events.events) if e.job_id == "c"]) == 1
            assert controller.snapshot().totals.cancelled + bench.started.count("c") >= 1


async def test_a_finished_job_whose_caller_is_cancelled_leaves_nothing_behind() -> None:
    bench = Bench()
    async with RateController(1) as controller:
        caller = spawn(controller.run(bench.job, "a"))
        await settle()
        bench.release("a")
        while not bench.ended:
            await asyncio.sleep(0)
        caller.cancel()  # the job ended; the caller has not resumed yet
        with pytest.raises(asyncio.CancelledError):
            await caller
        await settle()
        assert controller.snapshot().in_flight == 0


async def test_a_caller_cancellation_is_never_replaced_by_the_jobs_error() -> None:
    async def fails_while_unwinding() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise ValueError("rollback failed") from None

    async with RateController(1) as controller:
        caller = asyncio.create_task(controller.run(fails_while_unwinding))
        await settle()
        caller.cancel()
        with pytest.raises(asyncio.CancelledError):
            await caller
        await settle()
        assert controller.snapshot().totals.cancelled == 1
        assert controller.snapshot().totals.failed == 0


async def test_a_task_group_failure_cancels_its_controlled_jobs() -> None:
    bench = Bench()

    async def explode() -> None:
        await settle()
        raise KeyError("sibling")

    async with RateController(1) as controller:
        with pytest.raises(ExceptionGroup):
            async with asyncio.TaskGroup() as group:
                group.create_task(controller.run(bench.job, "running"))
                group.create_task(controller.run(bench.job, "queued"))
                group.create_task(explode())
        await settle()
        assert bench.started == ["running"]
        assert bench.cancelled == ["running"]
        assert controller.snapshot().totals.cancelled == 2


async def test_cancelling_a_wrapped_call_removes_it() -> None:
    bench = Bench()
    async with RateController(1) as controller:
        job = controller.wrap(bench.job)
        first, second = spawn(job("a")), spawn(job("b"))
        await settle()
        second.cancel()
        first.cancel()
        results = await asyncio.gather(first, second, return_exceptions=True)
        assert all(isinstance(result, asyncio.CancelledError) for result in results)
        await settle()
        assert controller.snapshot().queued == 0
    assert bench.started == ["a"]


async def test_cancelling_aclose_stops_the_wait_not_the_shutdown() -> None:
    bench = Bench()
    controller = RateController(1)
    running = spawn(controller.run(bench.job, "a"))
    queued = spawn(controller.run(bench.job, "b"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert controller.snapshot().state == "draining"
    assert not running.done()
    bench.release_all()
    await controller.aclose()
    assert list(await asyncio.gather(running, queued)) == ["a", "b"]
    assert controller.snapshot().state == "closed"


async def test_cancelling_the_task_inside_async_with_does_not_strand_jobs() -> None:
    bench = Bench()
    jobs: list[asyncio.Task[str]] = []

    async def owner() -> None:
        async with RateController(1) as controller:
            jobs.append(spawn(controller.run(bench.job, "a")))
            await asyncio.Event().wait()

    task = asyncio.create_task(owner())
    await settle()
    task.cancel()  # the block exits, which drains
    await settle()
    assert not task.done()
    bench.release("a")
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await jobs[0] == "a"


# A job that raises CancelledError although nobody cancelled it: the caller gets that
# same exception, as a plain await would, and it counts as a failure.
async def test_a_job_raising_cancelled_by_itself_is_a_failure_not_a_cancellation(
    recorder: EventRecorder,
) -> None:
    own = asyncio.CancelledError("the subscription was dropped")

    async def gives_up() -> None:
        await asyncio.sleep(0)
        raise own

    async def work() -> str:
        return "ok"

    async with RateController(1) as controller:
        controller.subscribe(recorder)
        with pytest.raises(asyncio.CancelledError) as info:
            await controller.run(gives_up)
        assert info.value is own
        current = asyncio.current_task()
        assert current is not None and current.cancelling() == 0
        assert await controller.run(work) == "ok"  # the slot came back
    first = finished(recorder.events)[0]
    assert (first.outcome, first.error) == ("failed", None)
    totals = controller.snapshot().totals
    assert (totals.failed, totals.cancelled) == (1, 0)


async def test_a_job_that_cancels_its_own_task_counts_as_failed() -> None:
    async def self_cancel() -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    async with RateController(1) as controller:
        with pytest.raises(asyncio.CancelledError):
            await controller.run(self_cancel)
        assert controller.snapshot().totals.failed == 1


async def test_a_rejected_caller_is_not_cancelled_by_the_refusal() -> None:
    bench = Bench()
    async with RateController(1, max_queued=1) as controller:
        tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
        await settle()
        with pytest.raises(QueueFullError):
            await controller.run(bench.job, "c")
        bench.release_all()
        await asyncio.gather(*tasks)


async def test_shutdown_outcomes_are_not_cancelled_errors() -> None:
    bench = Bench()
    controller = RateController(1)
    tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
    await settle()
    await controller.aclose(mode="cancel-pending")
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert all(isinstance(result, JobCancelledError) for result in results)
    assert not any(task.cancelled() for task in tasks)
