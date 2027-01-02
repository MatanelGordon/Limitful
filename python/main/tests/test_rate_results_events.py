"""Outcomes, events, job context and wrapping on a RateController."""

import asyncio
import contextvars
import dataclasses
import functools
from collections.abc import Callable, Coroutine
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401

from limitful import (
    ControllerClosedError,
    Err,
    InvalidJobOptionsError,
    JobCancelledError,
    JobFinished,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    Ok,
    QueueFullError,
    RateController,
    StateChanged,
    TaskFailedError,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _nothing() -> None:
    return None


async def _echo(*args: object, **kwargs: object) -> tuple[tuple[object, ...], dict[str, object]]:
    return args, kwargs


# ER-001 and ER-002 (as amended by D-247): await raises; capture gives Ok or Err.
async def test_outcomes_raise_by_default_and_capture_returns_them(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1, clock=clock) as controller:
        running = spawn(controller.run(bench.job, "a"))
        queued = spawn(controller.run(bench.job, "b", deadline=1))
        await settle()
        refused = await capture(controller.run(bench.job, "c"))
        assert isinstance(refused, Err) and isinstance(refused.error, QueueFullError)
        with pytest.raises(QueueFullError):
            refused.unwrap()
        await clock.advance(1)
        timed_out = await capture(queued)
        assert isinstance(timed_out, Err) and isinstance(timed_out.error, TimedOutError)
        bench.release("a")
        value = await capture(running)
        assert value == Ok("a") and value.unwrap() == "a"


# ER-004: a user-function failure is wrapped as TaskFailedError by capture.
# ER-005: which exposes the original exception as its cause.
async def test_the_original_exception_survives_both_forms() -> None:
    cause = KeyError("missing")
    boom = RuntimeError("load failed")
    boom.__cause__ = cause

    async def fail() -> None:
        raise boom

    async with RateController(1) as controller:
        with pytest.raises(RuntimeError) as raised:
            await controller.run(fail)
        result = await capture(controller.run(fail))
    assert raised.value is boom and boom.__cause__ is cause
    assert isinstance(result, Err) and isinstance(result.error, TaskFailedError)
    assert result.error.cause is boom


# A submission rejected before a job exists is a submission outcome.
async def test_a_rejection_is_not_a_job_completion(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1) as controller:
        tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
        await settle()
        controller.subscribe(recorder)
        with pytest.raises(QueueFullError) as info:
            await controller.run(bench.job, "c")
        assert info.value.job_id is None
        assert [type(event) for event in recorder.events] == [JobRejected]
        bench.release_all()
        await asyncio.gather(*tasks)


# JO-021: every submission yields exactly one terminal outcome.
async def test_each_accepted_job_has_exactly_one_terminal_outcome(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()

    async def fail() -> str:
        raise ValueError

    controller = RateController(1, execution_timeout=5, clock=clock)
    controller.subscribe(recorder)
    ok = spawn(controller.run(bench.job, "ok", id="ok"))
    bad = spawn(controller.run(fail, id="bad"))
    slow = spawn(controller.run(bench.job, "slow", id="slow"))
    shut = spawn(controller.run(bench.job, "shut", id="shut"))
    await settle()
    bench.release("ok")
    await clock.advance(5)
    await controller.aclose(mode="cancel-pending")
    results = await asyncio.gather(ok, bad, slow, shut, return_exceptions=True)
    assert [type(result) for result in results] == [
        str,
        ValueError,
        TimedOutError,
        JobCancelledError,
    ]
    assert [(event.job_id, event.outcome) for event in finished(recorder.events)] == [
        ("ok", "succeeded"),
        ("bad", "failed"),
        ("slow", "timed-out"),
        ("shut", "cancelled"),
    ]


# A returned value is a success whatever it is.
async def test_any_returned_value_is_passed_through_untouched() -> None:
    failure = ValueError("returned, not raised")

    async def returns_error() -> ValueError:
        return failure

    async with RateController(1) as controller:
        assert await controller.run(returns_error) is failure
        assert controller.snapshot().totals.failed == 0


# JO-012: priority never makes cancellation non-terminal, and options do not change each
# other's meaning.
async def test_options_combine_without_changing_each_others_meaning(
    clock: ManualClock,
) -> None:
    bench = Bench()
    calls = 0

    async def fail() -> str:
        nonlocal calls
        calls += 1
        raise ConnectionError

    async with RateController(1, max_queued=2, clock=clock) as controller:
        running = spawn(controller.run(bench.job, "a"))
        urgent = spawn(controller.run(bench.job, "urgent", id="u", priority=5, deadline=60))
        plain = spawn(controller.run(bench.job, "plain"))
        await settle()
        with pytest.raises(QueueFullError):  # priority does not open a place in the queue
            await controller.run(bench.job, "over", id="o", priority=100, deadline=60)
        urgent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await urgent
        bench.release_all()
        await asyncio.gather(running, plain)
        with pytest.raises(ConnectionError):
            await controller.run(fail, id="f", priority=2, deadline=1)
        options: dict[str, Any] = {"id": "z", "priority": 1, "cost": 1}
        with pytest.raises(InvalidJobOptionsError):
            await controller.run(fail, **options)
    assert calls == 1
    assert bench.started == ["a", "plain"]


# D-248: the job runs in its own task, in a copy of the submitter's context.
async def test_a_job_sees_the_submitters_context_and_its_own_info() -> None:
    request = contextvars.ContextVar("request", default="none")
    seen: list[tuple[str, str | None]] = []

    async def read() -> None:
        job = current_job()
        seen.append((request.get(), None if job is None else job.task_name))
        request.set("changed by the job")

    async def submit(controller: RateController, value: str) -> None:
        request.set(value)
        await controller.run(read)
        assert request.get() == value

    async with RateController(1) as controller:
        await asyncio.gather(submit(controller, "one"), submit(controller, "two"))
        assert current_job() is None
    assert seen == [("one", "read"), ("two", "read")]


async def test_the_task_name_looks_through_partial_and_wrap(recorder: EventRecorder) -> None:
    class Loader:
        async def __call__(self) -> None:
            return None

    async with RateController(1) as controller:
        controller.subscribe(recorder)
        await controller.run(functools.partial(_echo, 1))
        await controller.run(Loader())
        await controller.wrap(_nothing)()
        await controller.wrap(_nothing, name="renamed")()

        @controller.wrap
        async def bare() -> None:
            return None

        @controller.wrap(name="labelled")
        async def named(value: int) -> int:
            return value

        await bare()
        assert await named(3) == 3
    assert [event.task_name for event in recorder.of_type(JobStarted)] == [
        "_echo",
        "Loader",
        "_nothing",
        "renamed",
        "bare",
        "labelled",
    ]


async def test_wrapped_methods_keep_their_instance() -> None:
    controller = RateController(1)

    class Client:
        def __init__(self) -> None:
            self.base = 40

        async def add(self, extra: int) -> int:
            return self.base + extra

    async with controller:
        assert await controller.wrap(Client().add)(2) == 42


async def test_arguments_named_like_options_reach_a_wrapped_function() -> None:
    async with RateController(1) as controller:
        assert await controller.wrap(_echo)(id=1, priority=2) == ((), {"id": 1, "priority": 2})


async def test_a_coroutine_object_is_refused_with_the_fix(recorder: EventRecorder) -> None:
    async with RateController(1) as controller:
        coroutine: Any = _echo(1)
        with pytest.raises(TypeError, match=r"run\(fn, arg\), not run\(fn\(arg\)\)"):
            await controller.run(coroutine)
        assert coroutine.cr_frame is None  # closed, so no "never awaited" warning
        other: Any = _echo(1)
        with pytest.raises(TypeError, match="wrap"):
            controller.wrap(other)
        with pytest.raises(TypeError, match="takes a function, got int"):
            await controller.run(3)  # type: ignore[arg-type]  # the point of the test
        assert controller.snapshot().totals.accepted == 0


async def test_a_function_that_returns_no_awaitable_is_refused() -> None:
    def blocking() -> int:
        return 1

    async with RateController(1) as controller:
        untyped: Any = blocking
        with pytest.raises(TypeError, match="asyncio.to_thread"):
            await controller.run(untyped)
        result = await capture(asyncio.sleep(0, result=1))
        assert result == Ok(1)
        assert controller.snapshot().totals.failed == 1


async def test_an_async_generator_and_a_raising_function_are_job_failures() -> None:
    def broken() -> Any:
        raise LookupError("raised before returning an awaitable")

    async with RateController(1) as controller:
        with pytest.raises(LookupError):
            await controller.run(broken)
        result = await capture(controller.run(broken))
    assert isinstance(result, Err) and isinstance(result.error, TaskFailedError)


@pytest.mark.parametrize("name", ["", 3])
async def test_a_wrap_name_must_be_a_non_empty_string(name: Any) -> None:
    with pytest.raises(ValueError, match="name"):
        RateController(1).wrap(_nothing, name=name)


# OB-001: each lifecycle event fires on its occurrence with its documented payload.
async def test_events_carry_who_and_which(clock: ManualClock, recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, clock=clock, name="search") as controller:
        controller.subscribe(recorder)
        first = spawn(controller.run(bench.job, "a", id="1"))
        second = spawn(controller.run(bench.job, "b", id="2"))
        await clock.advance(3)
        bench.release("a")
        await settle()
        bench.release("b")
        await asyncio.gather(first, second)
    rows = [
        (type(e).__name__, e.source, e.occurred_at, getattr(e, "job_id", None))
        for e in recorder.events
        if not isinstance(e, StateChanged)
    ]
    assert rows == [
        ("JobStarted", "search", 0.0, "1"),
        ("JobQueued", "search", 0.0, "2"),
        ("JobFinished", "search", 3.0, "1"),
        ("JobStarted", "search", 3.0, "2"),
        ("JobFinished", "search", 3.0, "2"),
    ]
    started = recorder.of_type(JobStarted)
    assert [event.queued_for for event in started] == [0.0, 3.0]
    assert {event.task_name for event in started} == {"job"}
    assert {event.group for event in started} == {None}


# OB-001: a rejection's payload names its reason.
async def test_rejections_name_their_reason(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1))
    controller.subscribe(recorder)
    tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b", "c")]
    await settle()
    with pytest.raises(WaitingRoomFullError):
        await controller.run(bench.job, "d")
    bench.release_all()
    await asyncio.gather(*tasks)
    await controller.aclose()
    with pytest.raises(ControllerClosedError):
        await controller.run(bench.job, "e")
    assert [event.reason for event in recorder.of_type(JobRejected)] == [
        "waiting-room-full",
        "controller-closed",
    ]


# OB-002: with no handler subscribed, behaviour is the same.
# OB-003: a throwing handler does not break the controller or other handlers.
async def test_a_raising_subscriber_disturbs_nothing(
    loop_errors: list[dict[str, Any]], recorder: EventRecorder
) -> None:
    def broken(event: LimitfulEvent) -> None:
        raise ArithmeticError("listener bug")

    async def run_all(controller: RateController) -> list[str]:
        bench = Bench()
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(3)]
        await settle()
        bench.release_all()
        return await asyncio.gather(*tasks)

    async with RateController(1) as quiet:
        expected = await run_all(quiet)
    async with RateController(1) as observed:
        with observed.subscribe(broken), observed.subscribe(recorder):
            assert await run_all(observed) == expected
            assert observed.snapshot().totals == quiet.snapshot().totals
    assert len(finished(recorder.events)) == 3
    assert loop_errors
    assert {str(context["exception"]) for context in loop_errors} == {"listener bug"}
    loop_errors.clear()


# OB-005: a held snapshot does not change as the controller keeps working.
async def test_snapshots_are_frozen_values() -> None:
    async with RateController(1) as controller:
        before = controller.snapshot()
        assert controller.snapshot() == before
        await controller.run(_nothing)
        after = controller.snapshot()
    assert before.totals.accepted == 0  # the earlier value did not move
    assert (after.totals.accepted, after.totals.succeeded) == (1, 1)
    with pytest.raises(AttributeError):
        after.queued = 9  # type: ignore[misc]  # the point of the test


# OB-004: snapshot values agree with the events seen at that moment.
async def test_events_are_emitted_after_the_state_they_describe() -> None:
    bench = Bench()
    seen: list[tuple[str, int, int]] = []
    async with RateController(1) as controller:

        def note(event: LimitfulEvent) -> None:
            snapshot = controller.snapshot()
            seen.append((type(event).__name__, snapshot.in_flight, snapshot.queued))

        with controller.subscribe(note):
            tasks = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
            await settle()
            bench.release("a")
            await settle()
            bench.release("b")
            await asyncio.gather(*tasks)
    assert seen == [
        ("JobStarted", 1, 0),
        ("JobQueued", 1, 1),
        ("JobFinished", 0, 1),
        ("JobStarted", 1, 0),
        ("JobFinished", 0, 0),
    ]


async def test_a_listener_may_submit_more_work() -> None:
    bench = Bench()
    follow_ups: list[asyncio.Task[str]] = []
    async with RateController(1) as controller:

        def chain(event: LimitfulEvent) -> None:
            if isinstance(event, JobFinished) and not follow_ups:
                follow_ups.append(spawn(controller.run(bench.job, "next")))

        controller.subscribe(chain)
        first = spawn(controller.run(bench.job, "first"))
        await settle()
        bench.release_all()
        await first
        await settle()
        assert await follow_ups[0] == "next"
    assert bench.peak == 1


async def test_a_controller_belongs_to_one_loop() -> None:
    controller = RateController(1)
    await controller.run(_nothing)
    wrapped = controller.wrap(_nothing)

    def elsewhere() -> list[str]:
        async def attempt() -> list[str]:
            errors = []
            calls: tuple[Callable[[], Coroutine[Any, Any, object]], ...] = (
                lambda: controller.run(_nothing),
                wrapped,
                controller.aclose,
            )
            for call in calls:
                try:
                    await call()
                except RuntimeError as error:
                    errors.append(str(error))
            return errors

        return asyncio.run(attempt())

    errors = await asyncio.to_thread(elsewhere)
    assert len(errors) == 3 and all("another event loop" in error for error in errors)
    assert controller.snapshot().state == "running"
    await controller.aclose()


# ER-003: each kind of failure is its own library error.
async def test_each_failure_has_its_own_type(clock: ManualClock) -> None:
    bench = Bench()

    async def fail() -> str:
        raise ValueError

    async with RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock
    ) as controller:
        bad = await capture(controller.run(fail))
        options: dict[str, Any] = {"cost": 2}
        invalid = await capture(controller.run(fail, **options))
        running = asyncio.create_task(capture(controller.run(bench.job, "a")))
        queued = asyncio.create_task(capture(controller.run(bench.job, "b", deadline=1)))
        waiting = asyncio.create_task(capture(controller.run(bench.job, "c")))
        await settle()
        full = await capture(controller.run(bench.job, "d"))
        await clock.advance(1)
        timed = await queued
        await controller.aclose(mode="cancel-pending")
        outcomes = [bad, invalid, full, timed, await running, await waiting]
    kinds = [type(outcome.error) for outcome in outcomes if isinstance(outcome, Err)]
    assert kinds == [
        TaskFailedError,
        InvalidJobOptionsError,
        WaitingRoomFullError,
        TimedOutError,
        JobCancelledError,
        JobCancelledError,  # "c" got into the queue place that "b" gave up
    ]


# OB-006: payloads hold only immutable values.
async def test_event_payloads_expose_nothing_mutable(recorder: EventRecorder) -> None:
    async def fail() -> None:
        raise ValueError

    async with RateController(1) as controller:
        controller.subscribe(recorder)
        with pytest.raises(ValueError):
            await controller.run(fail)
    for event in recorder.events:
        for field in dataclasses.fields(event):
            value = getattr(event, field.name)
            assert isinstance(value, (str, int, float, Exception, type(None)))
        with pytest.raises(dataclasses.FrozenInstanceError):
            event.source = "other"  # type: ignore[misc]  # the point of the test


# OB-008: every announced non-execution is observable through events.
async def test_every_job_that_never_ran_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.job, "a", id="running"))
    timing_out = spawn(controller.run(bench.job, "b", id="timeout", deadline=1))
    cancelled = spawn(controller.run(bench.job, "c", id="cancelled"))
    shut_down = spawn(controller.run(bench.job, "d", id="shutdown"))
    await settle()
    cancelled.cancel()
    await clock.advance(1)
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(running, timing_out, cancelled, shut_down, return_exceptions=True)
    assert bench.started == ["a"]
    never_ran = [(event.job_id, event.outcome) for event in finished(recorder.events)][:3]
    assert never_ran == [
        ("cancelled", "cancelled"),
        ("timeout", "timed-out"),
        ("shutdown", "cancelled"),
    ]


async def test_nothing_runs_in_the_background_before_the_first_submission(
    clock: ManualClock,
) -> None:
    before = asyncio.all_tasks()
    async with RateController(
        3, queue_wait_timeout=1, execution_timeout=1, graceful_shutdown_period=1, clock=clock
    ) as controller:
        controller.can_start_now()
        controller.snapshot()
        await settle()
        assert asyncio.all_tasks() == before
        assert clock.pending_timers == 0
