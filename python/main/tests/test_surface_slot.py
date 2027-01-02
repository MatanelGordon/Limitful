"""`slot()`: a block that runs in the caller's own task while it holds capacity."""

import asyncio
import sys
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _surface_helpers import (
    TICKS,
    assert_nothing_left,
    close_within_one_settle,
    task_factory,  # noqa: F401
    ticks,
)

from limitful import (
    ControllerClosedError,
    DeadlineUnreachableError,
    Err,
    InvalidJobOptionsError,
    JobCancelledError,
    JobFinished,
    JobInfo,
    JobQueued,
    JobRejected,
    JobStarted,
    Ok,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _hold(controller: RateController, gate: asyncio.Event, **options: Any) -> str:
    async with controller.slot(**options):
        await gate.wait()
    return "left"


async def test_the_block_runs_in_the_callers_task_and_holds_capacity(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock, name="blocks")
    caller = asyncio.current_task()

    async with controller.slot() as job:
        assert asyncio.current_task() is caller
        assert job == JobInfo(job.id, "blocks", "slot", None)
        assert controller.snapshot().in_flight == 1
        assert not controller.can_start_now()

    assert controller.can_start_now()
    assert controller.snapshot().totals.succeeded == 1
    await assert_nothing_left(controller, clock)


async def test_current_job_is_the_slot_inside_the_block_only(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)
    assert current_job() is None

    async with controller.slot(id="outer") as job:
        assert current_job() == job
        assert job.id == "outer"

        async def child() -> JobInfo | None:
            return current_job()

        assert await asyncio.create_task(child()) == job
    assert current_job() is None

    async def nested() -> tuple[JobInfo | None, JobInfo | None]:
        before = current_job()
        async with controller.slot():
            pass
        return before, current_job()

    before, after = await controller.run(nested)
    assert before is not None
    assert after == before
    await controller.aclose()


async def test_the_ceiling_is_shared_with_submitted_jobs(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    gate = asyncio.Event()
    block = spawn(_hold(controller, gate))
    await settle()
    submitted = spawn(controller.run(bench.job, "a"))
    second = spawn(_hold(controller, gate))
    await settle()

    assert bench.started == []
    assert controller.snapshot().queued == 2

    gate.set()
    bench.release("a")

    assert [await block, await submitted, await second] == ["left", "a", "left"]
    await assert_nothing_left(controller, clock)


async def test_a_slot_emits_the_events_of_a_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock, name="events")
    controller.subscribe(recorder)
    gate = asyncio.Event()
    first = spawn(_hold(controller, gate, id="first"))
    second = spawn(_hold(controller, gate, id="second"))
    await settle()
    await clock.advance(2.0)
    gate.set()
    await asyncio.gather(first, second)

    assert [event.job_id for event in recorder.of_type(JobQueued)] == ["second"]
    assert [event.task_name for event in recorder.of_type(JobStarted)] == ["slot", "slot"]
    assert [(e.job_id, e.outcome, e.duration) for e in finished(recorder.events)] == [
        ("first", "succeeded", 2.0),
        ("second", "succeeded", 0.0),
    ]


async def test_priority_orders_queued_slots(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    order: list[str] = []
    gate = asyncio.Event()

    async def note(name: str, priority: int) -> None:
        async with controller.slot(priority=priority):
            order.append(name)

    holder = spawn(_hold(controller, gate))
    await settle()
    low = asyncio.create_task(note("low", 0))
    high = asyncio.create_task(note("high", 5))
    await settle()
    gate.set()
    await asyncio.gather(holder, low, high)

    assert order == ["high", "low"]


async def test_a_full_queue_rejects_the_block(clock: ManualClock, recorder: EventRecorder) -> None:
    controller = RateController(1, max_queued=1, clock=clock, name="full")
    controller.subscribe(recorder)
    gate = asyncio.Event()
    holders = [spawn(_hold(controller, gate)) for _ in range(2)]
    await settle()
    entered = False

    with pytest.raises(QueueFullError) as rejected:
        async with controller.slot():
            entered = True

    assert not entered
    assert rejected.value.source == "full"
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["queue-full"]
    assert current_job() is None
    gate.set()
    await asyncio.gather(*holders)
    await assert_nothing_left(controller, clock)


async def test_wait_overflow_holds_the_caller_outside_the_queue(clock: ManualClock) -> None:
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock)
    gate = asyncio.Event()
    holders = [spawn(_hold(controller, gate)) for _ in range(3)]
    await settle()
    assert controller.snapshot().waiting_for_queue == 1

    with pytest.raises(WaitingRoomFullError):
        async with controller.slot():
            pass

    gate.set()
    assert await asyncio.gather(*holders) == ["left"] * 3
    await assert_nothing_left(controller, clock)


async def test_the_pre_admission_timeout_ends_a_waiting_block(clock: ManualClock) -> None:
    controller = RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), pre_admission_timeout=2.0, clock=clock
    )
    gate = asyncio.Event()
    holders = [spawn(_hold(controller, gate)) for _ in range(2)]
    await settle()
    waiting = spawn(_hold(controller, gate))

    await clock.advance(2.0)

    with pytest.raises(TimedOutError) as timed_out:
        await waiting
    assert timed_out.value.stage == "pre-admission"
    gate.set()
    await asyncio.gather(*holders)
    await assert_nothing_left(controller, clock)


@pytest.mark.parametrize(
    ("limit", "options"), [(2.0, {}), (None, {"deadline": 2.0})], ids=["queue-wait", "deadline"]
)
async def test_a_queued_block_times_out_and_never_runs(
    clock: ManualClock, limit: float | None, options: dict[str, Any]
) -> None:
    controller = RateController(1, queue_wait_timeout=limit, clock=clock)
    gate = asyncio.Event()
    entered = False

    async def late() -> None:
        nonlocal entered
        async with controller.slot(**options):
            entered = True

    holder = spawn(_hold(controller, gate))
    await settle()
    waiting = asyncio.create_task(late())
    await clock.advance(1.999)
    assert not waiting.done()
    await clock.advance(0.002)

    with pytest.raises(TimedOutError) as timed_out:
        await waiting
    assert timed_out.value.stage == "queue-wait"
    gate.set()
    await holder
    assert not entered
    await assert_nothing_left(controller, clock)


async def test_a_zero_deadline_means_the_block_starts_now_or_never(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    async with controller.slot(deadline=0):
        waiting = spawn(_hold(controller, asyncio.Event(), deadline=0))
        await clock.advance(0.001)

        # A concurrency gate cannot prove the deadline unreachable, so it queued and expired.
        error = waiting.exception()
        assert isinstance(error, TimedOutError)
        assert not isinstance(error, DeadlineUnreachableError)
    await assert_nothing_left(controller, clock)


async def test_invalid_options_are_refused_when_slot_is_called() -> None:
    controller = RateController(1, name="strict")

    with pytest.raises(InvalidJobOptionsError) as invalid:
        controller.slot(cost=2)  # type: ignore[call-arg]  # a rate controller has no cost
    assert invalid.value.source == "strict"
    with pytest.raises(TypeError, match="unexpected keyword 'timeout'"):
        controller.slot(timeout=1)  # type: ignore[call-arg]  # not an option
    with pytest.raises(InvalidJobOptionsError):
        controller.slot(deadline=-1)
    assert controller.snapshot().totals.accepted == 0


def test_slot_needs_no_event_loop_until_it_is_entered() -> None:
    controller = RateController(1)

    controller.slot(priority=1)

    async def use() -> None:
        async with controller.slot():
            pass

    asyncio.run(use())


async def test_one_slot_value_is_entered_once(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)
    slot = controller.slot()

    async with slot:
        with pytest.raises(RuntimeError, match="only once"):
            async with slot:
                pass
    with pytest.raises(RuntimeError, match="only once"):
        async with slot:
            pass

    await assert_nothing_left(controller, clock)


async def test_an_error_in_the_block_propagates_unchanged_and_frees_the_slot(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    failure = ValueError("boom")

    async def use() -> None:
        async with controller.slot():
            raise failure

    with pytest.raises(ValueError) as raised:
        await use()

    assert raised.value is failure
    assert [(event.outcome, event.error) for event in finished(recorder.events)] == [
        ("failed", failure)
    ]
    await assert_nothing_left(controller, clock)


async def test_capture_sees_what_the_block_raised_as_that_jobs_failure(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock, name="blocks")
    failure = ValueError("boom")

    async def use() -> None:
        async with controller.slot(id="mine"):
            raise failure

    outcome = await capture(use())

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is failure
    assert (outcome.error.source, outcome.error.job_id) == ("blocks", "mine")
    await assert_nothing_left(controller, clock)


async def test_a_dependencys_refusal_inside_a_block_is_not_read_as_this_controllers(
    clock: ManualClock,
) -> None:
    outer = RateController(1, clock=clock, name="outer")
    inner = RateController(1, max_queued=1, clock=clock, name="inner")
    gate = asyncio.Event()
    holder = spawn(_hold(inner, gate))
    queued = spawn(_hold(inner, gate))
    await settle()

    async def use() -> None:
        async with outer.slot(), inner.slot():
            pass

    outcome = await capture(use())
    gate.set()
    await asyncio.gather(holder, queued)

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert isinstance(outcome.error.cause, QueueFullError)
    assert (outcome.error.source, outcome.error.cause.source) == ("outer", "inner")


async def test_a_blocks_own_refusal_stays_a_refusal_under_capture(clock: ManualClock) -> None:
    controller = RateController(1, execution_timeout=1.0, clock=clock, name="own")
    gate = asyncio.Event()
    block = asyncio.create_task(capture(_hold(controller, gate)))
    await clock.advance(2.0)
    gate.set()

    outcome = await block

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TimedOutError)
    await assert_nothing_left(controller, clock)


async def test_a_cancelled_error_of_the_blocks_own_making_is_a_failure(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)

    with pytest.raises(asyncio.CancelledError):
        async with controller.slot():
            raise asyncio.CancelledError

    assert [event.outcome for event in finished(recorder.events)] == ["failed"]
    await assert_nothing_left(controller, clock)


async def test_closing_a_generator_inside_a_block_counts_as_cancelled(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)

    async def pages() -> AsyncGenerator[int, None]:
        async with controller.slot():
            yield 1
            yield 2

    generator = pages()
    assert await anext(generator) == 1
    # Closed from another task, so the context differs from the one it was entered in.
    await asyncio.create_task(generator.aclose())

    assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]
    await assert_nothing_left(controller, clock)


# -- execution timeout --------------------------------------------------------


async def test_the_execution_timeout_cannot_stop_the_block_so_it_is_reported_on_exit(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, execution_timeout=5.0, clock=clock, name="slow")
    controller.subscribe(recorder)
    gate = asyncio.Event()
    block = spawn(_hold(controller, gate, id="overrun"))
    await settle()
    waiting = spawn(controller.run(bench.job, "next"))

    await clock.advance(20.0)

    # Still inside its block, still holding the only slot, nobody else has started.
    assert not block.done()
    assert controller.snapshot().in_flight == 1
    assert bench.started == []
    assert finished(recorder.events) == []

    gate.set()
    with pytest.raises(TimedOutError) as timed_out:
        await block
    assert timed_out.value.stage == "execution"
    assert (timed_out.value.source, timed_out.value.job_id) == ("slow", "overrun")
    bench.release("next")
    assert await waiting == "next"
    first = finished(recorder.events)[0]
    assert (first.job_id, first.outcome, first.duration) == ("overrun", "timed-out", 20.0)
    assert controller.snapshot().totals.timed_out == 1
    await assert_nothing_left(controller, clock)


async def test_a_block_that_leaves_before_the_execution_timeout_is_not_reported(
    clock: ManualClock,
) -> None:
    controller = RateController(1, execution_timeout=5.0, clock=clock)
    gate = asyncio.Event()
    block = spawn(_hold(controller, gate))
    await clock.advance(4.999)
    gate.set()

    assert await block == "left"
    assert controller.snapshot().totals.timed_out == 0
    await assert_nothing_left(controller, clock)


async def test_an_overrun_block_keeps_its_own_exception(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, execution_timeout=1.0, clock=clock)
    controller.subscribe(recorder)
    failure = KeyError("own")
    gate = asyncio.Event()

    async def use() -> None:
        async with controller.slot():
            await gate.wait()
            raise failure

    block = asyncio.create_task(use())
    await clock.advance(3.0)
    gate.set()

    with pytest.raises(KeyError) as raised:
        await block
    assert raised.value is failure
    assert [(e.outcome, e.error) for e in finished(recorder.events)] == [("timed-out", failure)]
    await assert_nothing_left(controller, clock)


async def test_cancelling_an_overrun_block_still_releases_it(clock: ManualClock) -> None:
    controller = RateController(1, execution_timeout=1.0, clock=clock)
    block = spawn(_hold(controller, asyncio.Event()))
    await clock.advance(3.0)

    block.cancel()

    with pytest.raises(asyncio.CancelledError):
        await block
    assert controller.snapshot().totals.timed_out == 1
    await assert_nothing_left(controller, clock)


# -- caller cancellation ------------------------------------------------------


async def test_cancelling_a_queued_caller_removes_the_block(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    gate = asyncio.Event()
    holder = spawn(_hold(controller, gate))
    waiting = spawn(_hold(controller, gate, id="gone"))
    await settle()

    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting
    assert controller.snapshot().queued == 0
    gate.set()
    await holder
    assert [(e.job_id, e.outcome) for e in finished(recorder.events)][0] == ("gone", "cancelled")
    await assert_nothing_left(controller, clock)


async def test_cancelling_the_caller_interrupts_the_block(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    block = spawn(_hold(controller, asyncio.Event()))
    await settle()

    block.cancel()

    with pytest.raises(asyncio.CancelledError):
        await block
    assert [event.outcome for event in finished(recorder.events)] == ["cancelled"]
    assert controller.snapshot().totals.cancelled == 1
    await assert_nothing_left(controller, clock)


@pytest.mark.parametrize("delay", TICKS)
@pytest.mark.usefixtures("task_factory")
async def test_cancelling_at_any_tick_around_the_grant_leaks_nothing(delay: int) -> None:
    clock = ManualClock()
    controller = RateController(1, execution_timeout=60.0, queue_wait_timeout=60.0, clock=clock)
    first_gate, second_gate = asyncio.Event(), asyncio.Event()
    holder = spawn(_hold(controller, first_gate))
    await settle()
    waiting = spawn(_hold(controller, second_gate))
    await settle()

    first_gate.set()
    await ticks(delay)
    waiting.cancel()
    second_gate.set()
    await settle()

    assert await holder == "left"
    assert waiting.cancelled() or waiting.result() == "left"
    totals = controller.snapshot().totals
    assert totals.succeeded + totals.cancelled == 2
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


@pytest.mark.parametrize("delay", TICKS)
@pytest.mark.usefixtures("task_factory")
async def test_cancelling_at_any_tick_of_a_free_slot_leaks_nothing(delay: int) -> None:
    clock = ManualClock()
    controller = RateController(1, clock=clock)
    inside: list[int] = []

    async def use() -> None:
        async with controller.slot():
            for step in range(5):
                inside.append(step)
                await asyncio.sleep(0)

    block = asyncio.create_task(use())
    await ticks(delay)
    block.cancel()
    await settle()

    assert block.done()
    assert block.cancelled() or inside == [0, 1, 2, 3, 4]
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


# -- shutdown -----------------------------------------------------------------


@pytest.mark.parametrize("grace", [None, 5.0], ids=["no-period", "period"])
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_shutdown_waits_for_an_open_block_and_never_cancels_it(
    mode: str, grace: float | None, recorder: EventRecorder
) -> None:
    clock = ManualClock()
    bench = Bench()
    controller = RateController(1, graceful_shutdown_period=grace, clock=clock)
    controller.subscribe(recorder)
    gate = asyncio.Event()
    block = spawn(_hold(controller, gate, id="open"))
    await settle()
    queued = spawn(controller.run(bench.job, "queued"))
    queued_block = spawn(_hold(controller, gate, id="queued-block"))
    await settle()

    closing = asyncio.create_task(controller.aclose(mode=mode))  # type: ignore[arg-type]  # a Literal
    await clock.advance(100.0)

    assert not closing.done()
    assert not block.done()
    assert block.cancelling() == 0
    if mode == "cancel-pending" or grace is not None:
        for waiting in (queued, queued_block):
            with pytest.raises(JobCancelledError) as cancelled:
                await waiting
            assert cancelled.value.stage == "queued"
        assert controller.snapshot().state == "cancelling"
    else:
        assert not queued.done()
        assert not queued_block.done()
        bench.release("queued")

    gate.set()
    assert await block == "left"
    await settle()
    assert closing.done()
    await closing
    assert controller.snapshot().state == "closed"
    open_job = next(e for e in finished(recorder.events) if e.job_id == "open")
    assert open_job.outcome == "succeeded"
    if mode == "drain" and grace is None:
        assert await queued == "queued"
        assert await queued_block == "left"
    await assert_nothing_left(controller, clock)


async def test_escalating_a_drain_still_only_waits_for_the_block(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    gate = asyncio.Event()
    block = spawn(_hold(controller, gate))
    await settle()
    draining = asyncio.create_task(controller.aclose())
    await settle()

    cancelling = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()

    assert not block.done()
    assert not draining.done()
    gate.set()
    await asyncio.gather(draining, cancelling)
    assert await block == "left"


async def test_a_closed_controller_refuses_a_new_block(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    await controller.aclose()

    with pytest.raises(ControllerClosedError):
        async with controller.slot():
            pytest.fail("the block ran")

    assert [e.reason for e in recorder.of_type(JobRejected)] == ["controller-closed"]
    assert recorder.of_type(JobFinished) == []


async def test_a_waiting_caller_is_turned_away_when_shutdown_begins(clock: ManualClock) -> None:
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock)
    gate = asyncio.Event()
    holders = [spawn(_hold(controller, gate)) for _ in range(2)]
    waiting = spawn(_hold(controller, gate))
    await settle()

    closing = asyncio.create_task(controller.aclose())
    await settle()

    with pytest.raises(ControllerClosedError):
        await waiting
    gate.set()
    await asyncio.gather(*holders)
    await closing


@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager tasks arrived in Python 3.12")
async def test_the_surfaces_work_with_an_eager_task_factory(clock: ManualClock) -> None:
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(asyncio.eager_task_factory)  # type: ignore[attr-defined, unused-ignore]  # 3.12+
    try:
        controller = RateController(2, execution_timeout=60.0, clock=clock)

        async def at_once(item: int) -> int:
            return item  # finished inside `create_task`

        async with controller.map(at_once, range(6), capture=True) as outcomes:
            assert [outcome async for outcome in outcomes] == [Ok(n) for n in range(6)]
        shared = controller.wrap(at_once, share_job_by=lambda item: item)
        deduplicated = controller.wrap(at_once, deduplicate_by=lambda item: item)
        assert [await shared(1), await shared(1), await deduplicated(2)] == [1, 1, 2]
        assert await deduplicated(2) == 2
        async with controller.slot():
            pass
    finally:
        loop.set_task_factory(previous)
    await assert_nothing_left(controller, clock)
