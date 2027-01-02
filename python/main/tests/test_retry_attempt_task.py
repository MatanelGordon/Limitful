"""Every attempt runs in its own task, so only a real request cancels the caller.

On CPython 3.11 and 3.12 a `TaskGroup` whose child fails while the group is already
exiting cancels its parent and never takes the request back.
"""

import asyncio
import contextlib
import gc
import weakref
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any

import pytest

import limitful
from limitful import (
    DeferredRetryQueue,
    Err,
    JobCancelledError,
    JobInfo,
    RetryExhaustedError,
    RetryFinished,
    TaskFailedError,
    capture,
)
from limitful._options import reset_current_job, set_current_job
from limitful._outcomes import mark_job_failure
from limitful.testing import EventRecorder, ManualClock, settle


def failing_while_exiting() -> tuple[Callable[[], Awaitable[None]], list[int]]:
    """A function whose TaskGroup child fails while the group is exiting."""
    calls: list[int] = []

    async def fail() -> None:
        raise ConnectionError("child")

    async def fn() -> None:
        calls.append(1)
        async with asyncio.TaskGroup() as group:
            group.create_task(fail())

    return fn, calls


def child_failures(error: RetryExhaustedError) -> list[str]:
    inner: list[str] = []
    for group in error.exceptions:
        assert isinstance(group, ExceptionGroup)
        inner.extend(str(child) for child in group.exceptions)
    return inner


async def test_a_child_failing_while_its_group_exits_is_retried_by_run() -> None:
    fn, calls = failing_while_exiting()

    with pytest.raises(RetryExhaustedError) as info:
        await limitful.retry(delay=0).run(fn)

    assert len(calls) == 3
    assert child_failures(info.value) == ["child"] * 3
    current = asyncio.current_task()
    assert current is not None and current.cancelling() == 0


async def test_a_child_failing_while_its_group_exits_is_retried_by_the_decorator() -> None:
    fn, calls = failing_while_exiting()

    with pytest.raises(RetryExhaustedError):
        await limitful.retry(delay=0)(fn)()

    assert len(calls) == 3


# The same call as a child of the caller's own group: the failure must surface.
async def test_that_failure_is_not_lost_inside_the_callers_task_group() -> None:
    fn, calls = failing_while_exiting()

    with pytest.raises(ExceptionGroup) as info:
        async with asyncio.TaskGroup() as group:
            group.create_task(limitful.retry(delay=0).run(fn))

    [error] = info.value.exceptions
    assert isinstance(error, RetryExhaustedError)
    assert len(calls) == 3


async def test_a_child_failing_while_its_group_exits_is_retried_by_the_queue(
    recorder: EventRecorder,
) -> None:
    fn, calls = failing_while_exiting()

    async with DeferredRetryQueue(fn, policy=limitful.retry(delay=0)) as queue:
        queue.subscribe(recorder)
        await queue.submit()

    [finished] = recorder.of_type(RetryFinished)
    assert isinstance(finished.outcome, Err)
    assert isinstance(finished.outcome.error, RetryExhaustedError)
    assert (finished.attempts, len(calls)) == (3, 3)


async def test_cancelling_the_caller_leaves_no_task_and_no_timer(clock: ManualClock) -> None:
    before = asyncio.all_tasks()
    unwound = False

    async def fn() -> None:
        nonlocal unwound
        try:
            await clock.sleep_until(100.0)
        finally:
            unwound = True

    task = asyncio.create_task(limitful.retry(clock=clock).run(fn))
    await settle()
    assert clock.pending_timers == 1

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert unwound and clock.pending_timers == 0
    assert asyncio.all_tasks() - before == set()


# The caller is not released until its attempt has really ended, and every request
# reaches the function, as it would with a direct await.
@pytest.mark.parametrize("absorbed", [1, 2])
async def test_a_caller_cancelled_twice_waits_for_the_attempt(
    absorbed: int, loop_errors: list[dict[str, Any]]
) -> None:
    before = asyncio.all_tasks()
    seen = 0
    release = asyncio.Event()
    ended = False

    async def fn() -> None:
        nonlocal seen, ended
        try:
            while True:
                try:
                    await release.wait()
                    break
                except asyncio.CancelledError:
                    seen += 1
                    if seen > absorbed:
                        raise
            raise ConnectionError("cleanup failed")
        finally:
            ended = True

    task = asyncio.create_task(limitful.retry(delay=0).run(fn))
    await settle()
    task.cancel()
    await settle()
    assert (seen, task.done()) == (1, False)
    task.cancel()
    await settle()
    assert seen == 2
    release.set()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert ended and asyncio.all_tasks() - before == set()
    del task
    assert loop_errors == []


async def test_the_function_runs_in_a_named_task_of_its_own() -> None:
    request: ContextVar[str] = ContextVar("request", default="unset")
    seen: dict[str, Any] = {}

    async def fetch_quote() -> None:
        inner = asyncio.current_task()
        assert inner is not None
        seen["task"] = inner
        seen["name"] = inner.get_name()
        seen["read"] = request.get()
        request.set("changed inside")

    request.set("req-7")
    await limitful.retry().run(fetch_quote)

    assert seen["task"] is not asyncio.current_task()
    assert "retry" in seen["name"] and "fetch_quote" in seen["name"]
    assert seen["read"] == "req-7"
    assert request.get() == "req-7"


async def test_the_function_still_sees_the_callers_job() -> None:
    info = JobInfo("job-1", "api", "task", None)
    seen: list[JobInfo | None] = []

    async def fn() -> None:
        seen.append(limitful.current_job())

    token = set_current_job(info)
    try:
        await limitful.retry().run(fn)
    finally:
        reset_current_job(token)

    assert seen == [info]


async def test_a_function_that_cancels_itself_is_not_retried() -> None:
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        raise asyncio.CancelledError("its own")

    with pytest.raises(asyncio.CancelledError):
        await limitful.retry(delay=0).run(fn)

    assert calls == 1


# A deferred job outlives the job that queued it, so it must not claim to be it.
async def test_a_deferred_job_does_not_inherit_the_submitters_job() -> None:
    request: ContextVar[str] = ContextVar("request", default="unset")
    seen: list[tuple[JobInfo | None, str]] = []
    info = JobInfo("job-1", "api", "handler", None)

    async def fn() -> None:
        seen.append((limitful.current_job(), request.get()))

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        token = set_current_job(info)
        try:
            request.set("req-7")
            await queue.submit()
            assert limitful.current_job() == info  # the submitter's own is untouched
        finally:
            reset_current_job(token)

    assert seen == [(None, "req-7")]


# Process-control exceptions still reach the caller's own frame.
@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit])
async def test_an_interrupt_reaches_the_caller_even_while_it_is_cancelled(
    kind: type[BaseException],
) -> None:
    async def fn() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise kind() from None

    caught: list[BaseException] = []

    async def caller() -> None:
        try:
            await limitful.retry().run(fn)
        except kind as error:
            caught.append(error)

    task = asyncio.create_task(caller())
    await settle()
    task.cancel()
    await asyncio.wait((task,))

    assert len(caught) == 1


@pytest.mark.parametrize("converts", [False, True], ids=["cancelled", "raises-its-own"])
async def test_a_queue_job_torn_down_mid_attempt_ends_its_attempt(
    converts: bool, recorder: EventRecorder
) -> None:
    before = asyncio.all_tasks()
    unwound = False

    async def fn() -> None:
        nonlocal unwound
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            if converts:
                raise ConnectionError("closed") from None
            raise
        finally:
            unwound = True

    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry())
    queue.subscribe(recorder)
    await queue.submit()
    await settle()
    for job_task in list(queue._tasks):
        job_task.cancel()
    await settle()

    [finished] = recorder.of_type(RetryFinished)
    assert isinstance(finished.outcome, Err)
    assert isinstance(finished.outcome.error, JobCancelledError)
    assert finished.outcome.error.stage == "executing"
    assert unwound
    await queue.aclose()
    assert asyncio.all_tasks() - before == set()


async def test_a_value_returned_after_swallowing_the_cancellation_is_dropped() -> None:
    async def fn() -> str:
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        return "done anyway"

    task = asyncio.create_task(limitful.retry().run(fn))
    await settle()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


# A job cancelled before its first step is reported from a callback, which must not
# run as part of the submitter's job either.
async def test_a_job_cancelled_before_its_first_step_is_reported_outside_any_job() -> None:
    request: ContextVar[str] = ContextVar("request", default="unset")
    seen: list[tuple[JobInfo | None, str]] = []
    info = JobInfo("job-1", "api", "handler", None)

    def listen(event: object) -> None:
        if isinstance(event, RetryFinished):
            seen.append((limitful.current_job(), request.get()))

    async def fn() -> None:
        pass

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        queue.subscribe(listen)
        token = set_current_job(info)
        try:
            request.set("req-7")
            await queue.submit()
            for job_task in list(queue._tasks):
                job_task.cancel()
        finally:
            reset_current_job(token)
        await settle()

    assert seen == [(None, "req-7")]


# RD-003: once retry gives up, nothing of it keeps the arguments alive, as after a
# direct call, without waiting for the garbage collector.
@pytest.mark.parametrize("ending", ["exhausted", "unchanged", "succeeded"])
async def test_the_arguments_are_freed_without_the_garbage_collector(
    ending: str, clock: ManualClock
) -> None:
    class Argument:
        pass

    calls = 0

    async def fn(argument: Argument) -> None:
        nonlocal calls
        calls += 1
        if ending == "succeeded" and calls == 2:
            return
        raise ValueError("bad") if ending == "unchanged" else ConnectionError("down")

    async def use() -> "weakref.ref[Argument]":
        argument = Argument()
        with contextlib.suppress(RetryExhaustedError, ValueError):
            policy = limitful.retry(on=ConnectionError, delay=0, clock=clock)
            await policy.run(fn, argument)
        return weakref.ref(argument)

    gc.disable()
    try:
        argument = await use()
        await settle()
        assert argument() is None
    finally:
        gc.enable()


async def submit(source: str, job_id: str, failure: Exception) -> None:
    """A stand-in for a utility's submission: it marks the failure as a real one does."""
    await asyncio.sleep(0)
    mark_job_failure(failure, source=source, job_id=job_id)
    raise failure


def origin(outcome: object) -> tuple[str | None, str | None]:
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    return outcome.error.source, outcome.error.job_id


# RD-011: an attempt runs in its own task, and each caller of one failed batch still
# learns which of its submissions failed.
@pytest.mark.parametrize("sources", [("acc", "acc", "acc"), ("a", "b", "c")])
async def test_each_caller_of_a_shared_failure_gets_its_own_provenance(
    sources: tuple[str, str, str],
) -> None:
    shared = ValueError("batch")
    policy = limitful.retry(on=OSError)

    outcomes = await asyncio.gather(
        *(capture(policy.run(submit, source, f"j{n}", shared)) for n, source in enumerate(sources))
    )

    assert [origin(outcome) for outcome in outcomes] == [
        (source, f"j{n}") for n, source in enumerate(sources)
    ]


# RD-011: also when the shared failure arrives only after a retry.
async def test_provenance_follows_the_last_attempt() -> None:
    shared = ValueError("batch")

    async def caller(number: int) -> object:
        made = 0

        async def fn() -> None:
            nonlocal made
            made += 1
            if made == 1:
                raise ConnectionError("first")
            await submit("acc", f"j{number}", shared)

        return await capture(limitful.retry(on=ConnectionError, delay=0).run(fn))

    outcomes = await asyncio.gather(*(caller(number) for number in range(3)))

    assert [origin(outcome) for outcome in outcomes] == [("acc", f"j{n}") for n in range(3)]
