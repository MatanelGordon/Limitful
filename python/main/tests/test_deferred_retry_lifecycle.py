"""Shutdown of the deferred queue: drain, cancel-pending, escalation and cancellation."""

import asyncio
import sys
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

import limitful
from limitful import (
    ControllerClosedError,
    DeferredRetryQueue,
    Err,
    JobCancelledError,
    Ok,
    RetryExhaustedError,
    RetryFinished,
    StateChanged,
    TaskFailedError,
)
from limitful._resource import CloseMode
from limitful.testing import EventRecorder, ManualClock, settle


class Work:
    """Jobs that wait for a gate by name, then succeed or fail as told."""

    def __init__(self) -> None:
        self.gates: dict[str, asyncio.Event] = {}
        self.failing: set[str] = set()
        self.calls: list[str] = []
        self.cancelled: list[str] = []

    async def __call__(self, name: str) -> str:
        self.calls.append(name)
        gate = self.gates.get(name)
        if gate is not None:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                self.cancelled.append(name)
                raise
        if name in self.failing:
            raise ConnectionError(name)
        return name


@pytest_asyncio.fixture(autouse=True)
async def nothing_left_over(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> AsyncIterator[None]:
    """After every shutdown: no armed timer and nothing on the loop's error handler."""
    yield
    assert clock.pending_timers == 0
    assert loop_errors == []


def results(recorder: EventRecorder) -> dict[str, RetryFinished]:
    events = recorder.of_type(RetryFinished)
    by_id = {event.job_id: event for event in events}
    assert len(by_id) == len(events), "a job reported its end twice"
    return by_id


def cancelled_while_queued(event: RetryFinished) -> JobCancelledError:
    assert isinstance(event.outcome, Err)
    error = event.outcome.error
    assert isinstance(error, JobCancelledError)
    assert (error.stage, error.job_id) == ("queued", event.job_id)
    return error


def states(recorder: EventRecorder) -> list[str]:
    return [event.current for event in recorder.of_type(StateChanged)]


def build(
    work: Work, clock: ManualClock, recorder: EventRecorder, attempts: int = 3
) -> "DeferredRetryQueue[str]":
    policy = limitful.retry(attempts=attempts, delay=10.0, clock=clock)
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(work, policy=policy, name="jobs")
    queue.subscribe(recorder)
    return queue


# LC-001: drain completes everything, pending retries included, with their backoff.
async def test_drain_runs_pending_retries(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    work = Work()
    work.failing.add("a")
    queue = build(work, clock, recorder)
    job_id = await queue.submit("a")
    await settle()

    closing = asyncio.create_task(queue.aclose())
    await clock.advance(10.0)
    assert not closing.done()
    work.failing.clear()
    await clock.advance(10.0)
    await closing

    assert results(recorder)[job_id].outcome == Ok("a")
    assert results(recorder)[job_id].attempts == 3
    assert states(recorder) == ["draining", "closed"]
    assert clock.pending_timers == 0 and loop_errors == []


# LC-001: leaving `async with` drains.
async def test_leaving_the_block_drains(clock: ManualClock, recorder: EventRecorder) -> None:
    work = Work()
    async with build(work, clock, recorder) as queue:
        await queue.submit("a")
        await queue.submit("b")

    assert work.calls == ["a", "b"]
    assert len(results(recorder)) == 2


# LC-002: cancel-pending ends delayed jobs as cancelled, without another attempt.
async def test_cancel_pending_reports_every_delayed_job(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    work = Work()
    work.failing.update({"a", "b"})
    queue = build(work, clock, recorder)
    ids = [await queue.submit("a"), await queue.submit("b")]
    await settle()
    assert clock.pending_timers == 2

    await queue.aclose(mode="cancel-pending")

    for job_id in ids:
        event = results(recorder)[job_id]
        error = cancelled_while_queued(event)
        assert isinstance(error.__cause__, ConnectionError)
        assert event.attempts == 1
    assert work.calls == ["a", "b"]
    assert queue.snapshot().totals.cancelled == 2
    assert states(recorder) == ["cancelling", "closed"]
    assert clock.now() == 0.0 and clock.pending_timers == 0 and loop_errors == []


# LC-002: whichever tick cancel-pending lands on, no attempt starts after it, and a
# job that has not started its first attempt never does.
@pytest.mark.parametrize("ticks", range(30))
async def test_no_attempt_starts_after_cancel_pending(
    ticks: int, clock: ManualClock, recorder: EventRecorder
) -> None:
    late: list[bool] = []

    async def fn() -> None:
        late.append("cancelling" in states(recorder))
        raise ConnectionError("down")

    policy = limitful.retry(attempts=100, delay=0, clock=clock)
    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=policy)
    queue.subscribe(recorder)
    job_id = await queue.submit()
    for _ in range(ticks):
        await asyncio.sleep(0)

    await queue.aclose(mode="cancel-pending")

    assert not any(late)
    event = results(recorder)[job_id]
    cancelled_while_queued(event)
    assert event.attempts == len(late)
    assert queue.snapshot().totals.started == min(1, len(late))
    if ticks == 0:
        assert late == []


# LC-003: an attempt already running finishes and is not cancelled.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_a_running_attempt_finishes(
    mode: CloseMode, clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    work.gates["a"] = asyncio.Event()
    queue = build(work, clock, recorder)
    job_id = await queue.submit("a")
    await settle()

    closing = asyncio.create_task(queue.aclose(mode=mode))
    await clock.advance(1_000.0)
    assert not closing.done()
    work.gates["a"].set()
    await closing

    assert results(recorder)[job_id].outcome == Ok("a")
    assert work.cancelled == []


# LC-003: after it, a retry that would follow is a pending one, so it is cancelled;
# a final failure is reported as itself.
async def test_cancel_pending_after_the_running_attempt_fails(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    for name in ("retries", "declined"):
        work.gates[name] = asyncio.Event()
        work.failing.add(name)
    attempts: list[limitful.RetryEvent] = []

    def classify(error: Exception, context: limitful.RetryContext) -> limitful.OutcomeClass:
        return "caller-error" if str(error) == "declined" else "transient-failure"

    def never(context: limitful.RetryContext) -> float:
        raise AssertionError("no delay is computed for a job that is being cancelled")

    policy = limitful.retry(backoff=never, classify=classify, on_event=attempts.append, clock=clock)
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(work, policy=policy)
    queue.subscribe(recorder)
    retries, declined = await queue.submit("retries"), await queue.submit("declined")
    await settle()

    closing = asyncio.create_task(queue.aclose(mode="cancel-pending"))
    await settle()
    for gate in work.gates.values():
        gate.set()
    await closing

    cancelled_while_queued(results(recorder)[retries])
    outcome = results(recorder)[declined].outcome
    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert [e.next_delay for e in attempts if isinstance(e, limitful.AttemptFailed)] == [None, None]


async def test_cancel_pending_keeps_a_real_exhaustion(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    work.gates["a"] = asyncio.Event()
    work.failing.add("a")
    queue = build(work, clock, recorder, attempts=1)
    job_id = await queue.submit("a")
    await settle()

    closing = asyncio.create_task(queue.aclose(mode="cancel-pending"))
    await settle()
    work.gates["a"].set()
    await closing

    outcome = results(recorder)[job_id].outcome
    assert isinstance(outcome, Err) and isinstance(outcome.error, RetryExhaustedError)


# LC-004: both modes refuse new work from the moment shutdown starts.
# QA-016: enqueue after shutdown began fails.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_submissions_after_close_are_refused(
    mode: CloseMode, clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    work.gates["a"] = asyncio.Event()
    queue = build(work, clock, recorder)
    await queue.submit("a")
    await settle()
    closing = asyncio.create_task(queue.aclose(mode=mode))
    await settle()

    with pytest.raises(ControllerClosedError) as info:
        await queue.submit("b")
    assert info.value.source == "jobs"
    work.gates["a"].set()
    await closing
    with pytest.raises(ControllerClosedError):
        await queue.submit("c")

    assert queue.snapshot().totals.rejected == 2
    assert work.calls == ["a"]


# LC-010: cancel-pending during a drain cancels what is still waiting.
async def test_a_drain_escalates_to_cancel_pending(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    work = Work()
    work.failing.add("delayed")
    work.gates["running"] = asyncio.Event()
    queue = build(work, clock, recorder)
    delayed, running = await queue.submit("delayed"), await queue.submit("running")
    await settle()
    draining = asyncio.create_task(queue.aclose())
    await settle()
    assert results(recorder) == {}

    escalating = asyncio.create_task(queue.aclose(mode="cancel-pending"))
    await settle()

    cancelled_while_queued(results(recorder)[delayed])
    assert not draining.done() and not escalating.done()
    work.gates["running"].set()
    await asyncio.gather(draining, escalating)
    assert results(recorder)[running].outcome == Ok("running")
    assert states(recorder) == ["draining", "cancelling", "closed"]
    assert clock.pending_timers == 0 and loop_errors == []


# LC-011: a drain after cancel-pending restores nothing.
async def test_a_drain_after_cancel_pending_changes_nothing(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    work.failing.add("delayed")
    work.gates["running"] = asyncio.Event()
    queue = build(work, clock, recorder)
    delayed = await queue.submit("delayed")
    await queue.submit("running")
    await settle()
    closing = asyncio.create_task(queue.aclose(mode="cancel-pending"))
    again = asyncio.create_task(queue.aclose())
    await settle()

    cancelled_while_queued(results(recorder)[delayed])
    work.gates["running"].set()
    await asyncio.gather(closing, again)
    await queue.aclose()

    assert work.calls == ["delayed", "running"]
    assert states(recorder) == ["cancelling", "closed"]


async def test_cancelling_aclose_stops_the_waiting_not_the_shutdown(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    work = Work()
    work.failing.add("a")
    queue = build(work, clock, recorder, attempts=2)
    job_id = await queue.submit("a")
    await settle()
    closing = asyncio.create_task(queue.aclose())
    await settle()

    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    await clock.advance(10.0)

    assert results(recorder)[job_id].attempts == 2
    assert states(recorder) == ["draining", "closed"]
    await queue.aclose()
    assert clock.pending_timers == 0 and loop_errors == []


# `submit` never suspends, so a caller's cancellation cannot land inside it and
# leave a job half accepted.
async def test_submit_completes_on_its_first_step(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    queue = build(work, clock, recorder)
    submitting = queue.submit("a")

    with pytest.raises(StopIteration) as done:
        submitting.send(None)

    assert isinstance(done.value.value, str)
    assert queue.snapshot().totals.accepted == 1
    await queue.aclose()
    assert list(results(recorder)) == [done.value.value]


async def test_a_caller_cancelled_after_submit_does_not_cancel_the_job(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    work = Work()
    queue = build(work, clock, recorder)

    async def handler() -> None:
        await queue.submit("a")
        await asyncio.Event().wait()

    handling = asyncio.create_task(handler())
    await asyncio.sleep(0)
    handling.cancel()
    with pytest.raises(asyncio.CancelledError):
        await handling
    await settle()

    assert work.calls == ["a"]
    assert [event.outcome for event in recorder.of_type(RetryFinished)] == [Ok("a")]
    await queue.aclose()


async def test_closing_an_unused_queue(clock: ManualClock, recorder: EventRecorder) -> None:
    queue = build(Work(), clock, recorder)

    await queue.aclose()

    assert states(recorder) == ["draining", "closed"]
    assert clock.pending_timers == 0


@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager task factories are 3.12+")
async def test_a_close_that_lands_between_the_hook_and_the_wait(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    # With eager tasks, `aclose` started by a hook changes the state at once.
    asyncio.get_running_loop().set_task_factory(getattr(asyncio, "eager_task_factory"))  # noqa: B009
    work = Work()
    work.failing.add("a")
    closers: list[asyncio.Task[None]] = []

    def close_on_failure(_: limitful.RetryEvent) -> None:
        closers.append(asyncio.create_task(queue.aclose(mode="cancel-pending")))

    policy = limitful.retry(delay=60.0, on_event=close_on_failure, clock=clock)
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(work, policy=policy)
    queue.subscribe(recorder)
    job_id = await queue.submit("a")
    await settle()
    await closers[0]

    cancelled_while_queued(results(recorder)[job_id])
    assert work.calls == ["a"] and clock.pending_timers == 0


# The clock is the caller's code too: if it fails, the job still ends, loudly.
async def test_a_broken_clock_ends_the_job_and_is_reported(
    recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    bug = OSError("no clock")

    class Broken:
        def now(self) -> float:
            return 0.0

        async def sleep_until(self, deadline: float, /) -> None:
            raise bug

    work = Work()
    work.failing.add("a")
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(work, policy=limitful.retry(clock=Broken()))
    queue.subscribe(recorder)
    job_id = await queue.submit("a")
    await queue.aclose()

    outcome = results(recorder)[job_id].outcome
    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is bug
    assert [context["exception"] for context in loop_errors] == [bug]
    loop_errors.clear()  # expected here; the fixture asserts there is nothing else
