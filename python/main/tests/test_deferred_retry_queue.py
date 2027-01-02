"""The fire-and-forget path: acceptance, the bound, outcomes, events and the snapshot."""

import asyncio
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from typing import Any

import pytest

import limitful
from limitful import (
    AttemptFailed,
    DeferredRetryQueue,
    Err,
    JobCancelledError,
    LimitfulEvent,
    Ok,
    QueueFullError,
    RetryContext,
    RetryEvent,
    RetryExhaustedError,
    RetryFinished,
    TaskFailedError,
    capture,
)
from limitful._outcomes import mark_job_failure
from limitful.testing import EventRecorder, ManualClock, settle


class Endpoint:
    """A delivery that fails until told otherwise, and records what it was asked."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self.down: set[str] = set()
        self.calls: list[tuple[str, float]] = []

    async def deliver(self, url: str) -> str:
        self.calls.append((url, self.clock.now()))
        if url in self.down:
            raise ConnectionError(f"{url} refused")
        return f"sent {url}"


def finished(recorder: EventRecorder) -> dict[str, RetryFinished]:
    events = recorder.of_type(RetryFinished)
    by_id = {event.job_id: event for event in events}
    assert len(by_id) == len(events), "a job reported its end twice"
    return by_id


def error_of(event: RetryFinished) -> Exception:
    assert isinstance(event.outcome, Err)
    return event.outcome.error


# RD-015: the caller has the job id before any attempt runs, and learns the outcome
# from an event.
async def test_submit_returns_before_the_first_attempt(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    endpoint = Endpoint(clock)

    async with DeferredRetryQueue(endpoint.deliver, policy=limitful.retry(clock=clock)) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit("/a")
        assert endpoint.calls == []
        assert recorder.of_type(RetryFinished) == []
        await settle()

        event = finished(recorder)[job_id]
        assert event.outcome == Ok("sent /a")
        assert (event.attempts, event.source, event.occurred_at) == (1, queue.name, 0.0)
    assert clock.pending_timers == 0


# RD-016: ultimate failure is reported through an event once the budget is spent.
async def test_exhaustion_is_reported_once_after_every_delay(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    endpoint = Endpoint(clock)
    endpoint.down.add("/a")
    policy = limitful.retry(attempts=3, delay=10.0, clock=clock)

    async with DeferredRetryQueue(endpoint.deliver, policy=policy, clock=clock) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit("/a")
        await clock.advance(9.999)
        assert len(endpoint.calls) == 1
        assert queue.snapshot().delayed == 1
        await clock.advance(0.001)
        assert len(endpoint.calls) == 2
        await clock.advance(10.0)

        event = finished(recorder)[job_id]
        error = error_of(event)
        assert isinstance(error, RetryExhaustedError)
        assert (event.attempts, error.attempts) == (3, 3)
        assert (error.source, error.job_id) == (queue.name, job_id)
        assert [str(inner) for inner in error.exceptions] == ["/a refused"] * 3
        assert queue.snapshot().pending == 0

    assert [at for _, at in endpoint.calls] == [0.0, 10.0, 20.0]
    assert clock.pending_timers == 0 and loop_errors == []


async def test_a_declined_failure_arrives_as_the_jobs_own(recorder: EventRecorder) -> None:
    original = PermissionError("no")

    async def fn() -> None:
        raise original

    async with DeferredRetryQueue(fn, policy=limitful.retry(on=ConnectionError)) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()
        await settle()

        event = finished(recorder)[job_id]
        error = error_of(event)
        assert isinstance(error, TaskFailedError)
        assert error.cause is original
        assert (error.source, error.job_id, event.attempts) == (queue.name, job_id, 1)


# The queue is a submission: its job's failure carries its own name and job id,
# also when a utility inside had marked it or another job raised the same object.
@pytest.mark.parametrize("marked_inside", [False, True])
async def test_each_job_reports_its_own_id_for_a_shared_exception(
    marked_inside: bool, recorder: EventRecorder
) -> None:
    shared = PermissionError("cached")

    async def fn() -> None:
        if marked_inside:
            mark_job_failure(shared, source="api", job_id="job-1")
        raise shared

    async with DeferredRetryQueue(fn, policy=limitful.retry(on=ConnectionError)) as queue:
        queue.subscribe(recorder)
        ids = [await queue.submit(), await queue.submit()]
        await settle()

        for job_id in ids:
            error = error_of(finished(recorder)[job_id])
            assert isinstance(error, TaskFailedError)
            assert (error.source, error.job_id) == (queue.name, job_id)


async def test_the_hook_hears_the_end_without_any_subscriber(
    loop_errors: list[dict[str, Any]],
) -> None:
    heard: list[RetryEvent] = []

    def hook(event: RetryEvent) -> None:
        heard.append(event)
        raise LookupError("telemetry")

    async def fn() -> str:
        return "done"

    async with DeferredRetryQueue(fn, policy=limitful.retry(on_event=hook)) as queue:
        job_id = await queue.submit()

    [event] = heard
    assert isinstance(event, RetryFinished)
    assert (event.job_id, event.outcome) == (job_id, Ok("done"))
    assert len(loop_errors) == 1


# D-250: a job that a controller cancelled ends at once with that error.
@pytest.mark.parametrize(
    "raised",
    [
        JobCancelledError("executing", source="api"),
        limitful.ControllerClosedError(source="api"),
        limitful.InvalidJobOptionsError("bad", source="api"),
        QueueFullError(source="api"),
    ],
)
async def test_a_terminal_or_refused_attempt_ends_the_job(
    raised: limitful.LimitfulError, recorder: EventRecorder
) -> None:
    async def fn() -> None:
        raise raised

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()
        await settle()

        assert error_of(finished(recorder)[job_id]) is raised
        assert finished(recorder)[job_id].attempts == 1


async def test_a_broken_classifier_ends_the_job_and_is_reported_twice_over(
    recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    bug = LookupError("classify is broken")

    def broken(error: Exception, context: RetryContext) -> limitful.OutcomeClass:
        raise bug

    async def fn() -> None:
        raise ConnectionError("down")

    async with DeferredRetryQueue(fn, policy=limitful.retry(classify=broken)) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()
        await settle()

        error = error_of(finished(recorder)[job_id])
        assert isinstance(error, TaskFailedError)
        assert error.cause is bug
        assert queue.snapshot().pending == 0

    assert [context["exception"] for context in loop_errors] == [bug]


async def test_a_cancellation_from_inside_the_function_cancels_the_job(
    recorder: EventRecorder,
) -> None:
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        raise asyncio.CancelledError

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()
        await settle()

        error = error_of(finished(recorder)[job_id])
        assert isinstance(error, JobCancelledError)
        assert error.stage == "executing"
        assert queue.snapshot().totals.cancelled == 1
    assert calls == 1


async def test_a_base_exception_is_reported_and_not_retried(
    recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    class Stop(BaseException):
        pass

    stop = Stop()

    async def fn() -> None:
        raise stop

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()
        await settle()

        event = finished(recorder)[job_id]
        error = error_of(event)
        assert isinstance(error, JobCancelledError)
        assert error.__cause__ is stop
        assert event.attempts == 1

    assert [context["exception"] for context in loop_errors] == [stop]


# A loop being torn down cancels the queue's own tasks; no job ends in silence.
@pytest.mark.parametrize("started", [False, True])
async def test_a_job_task_cancelled_from_outside_is_still_reported(
    started: bool, clock: ManualClock, recorder: EventRecorder
) -> None:
    endpoint = Endpoint(clock)
    endpoint.down.add("/a")
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(
        endpoint.deliver, policy=limitful.retry(delay=60.0, clock=clock)
    )
    queue.subscribe(recorder)
    job_id = await queue.submit("/a")
    if started:
        await settle()

    for task in list(queue._tasks):
        task.cancel()
    await settle()

    error = error_of(finished(recorder)[job_id])
    assert isinstance(error, JobCancelledError)
    assert error.stage == "queued"
    assert queue.snapshot().pending == 0
    await queue.aclose()
    assert clock.pending_timers == 0


# QA-001: enqueue succeeds while below capacity.
# QA-002, QA-003: a full queue rejects at once, with no configuration.
# QA-010: depth never exceeds the bound. QA-011: nothing accepted is evicted.
async def test_a_full_queue_rejects_the_newcomer(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    endpoint = Endpoint(clock)
    endpoint.down.update({"/a", "/b"})
    policy = limitful.retry(attempts=2, delay=10.0, clock=clock)

    async with DeferredRetryQueue(endpoint.deliver, policy=policy, max_queued=2) as queue:
        queue.subscribe(recorder)
        first = await queue.submit("/a")
        second = await queue.submit("/b")
        with pytest.raises(QueueFullError) as info:
            await queue.submit("/c")
        assert info.value.source == queue.name
        assert info.value.job_id is None
        assert queue.snapshot().pending == 2

        await settle()
        with pytest.raises(QueueFullError):  # waiting out a delay still counts
            await queue.submit("/c")
        endpoint.down.clear()
        await clock.advance(10.0)

        assert set(finished(recorder)) == {first, second}
        await queue.submit("/c")  # room again
        await settle()
        totals = queue.snapshot().totals
        assert (totals.accepted, totals.rejected, totals.succeeded) == (3, 2, 3)
    assert [url for url, _ in endpoint.calls] == ["/a", "/b", "/a", "/b", "/c"]


# QA-022: with no configured bound, 1024 are accepted and the next is rejected.
async def test_the_default_bound_is_1024(clock: ManualClock) -> None:
    async def fn(number: int) -> None:
        return None

    queue: DeferredRetryQueue[int] = DeferredRetryQueue(fn, policy=limitful.retry(clock=clock))
    assert queue.snapshot().max_queued == 1024
    for number in range(1024):
        await queue.submit(number)

    with pytest.raises(QueueFullError):
        await queue.submit(1024)
    await queue.aclose()

    assert queue.snapshot().totals.succeeded == 1024


# QA-012: every accepted job reaches exactly one terminal outcome.
async def test_every_job_ends_exactly_once(
    clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    endpoint = Endpoint(clock)
    endpoint.down.update({"/1", "/3"})
    policy = limitful.retry(delay=1.0, clock=clock)
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(endpoint.deliver, policy=policy)
    queue.subscribe(recorder)
    ids = [await queue.submit(f"/{number}") for number in range(5)]
    assert len(set(ids)) == 5

    closing = asyncio.create_task(queue.aclose())
    await clock.advance(5.0)
    await closing

    assert sorted(finished(recorder)) == sorted(ids)
    totals = queue.snapshot().totals
    assert (totals.started, totals.succeeded, totals.failed) == (5, 3, 2)
    assert clock.pending_timers == 0 and loop_errors == []


async def test_a_final_timeout_is_counted_apart() -> None:
    async def fn() -> None:
        raise limitful.TimedOutError("execution")

    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry())
    await queue.submit()
    await queue.aclose()

    totals = queue.snapshot().totals
    assert (totals.timed_out, totals.failed) == (1, 0)


async def test_the_snapshot_counts_running_and_delayed_jobs(clock: ManualClock) -> None:
    gate = asyncio.Event()

    async def fn(kind: str) -> None:
        if kind == "fails":
            raise ConnectionError("down")
        await gate.wait()

    policy = limitful.retry(attempts=2, delay=10.0, clock=clock)
    queue: DeferredRetryQueue[str] = DeferredRetryQueue(fn, policy=policy, max_queued=5)
    before = queue.snapshot()
    await queue.submit("runs")
    await queue.submit("fails")
    await settle()

    during = queue.snapshot()
    assert (during.pending, during.delayed, during.max_queued) == (2, 1, 5)
    assert (before.pending, before.totals.accepted) == (0, 0)  # a snapshot does not move

    gate.set()
    await clock.advance(10.0)
    assert (queue.snapshot().pending, queue.snapshot().delayed) == (0, 0)
    await queue.aclose()


async def test_the_hook_and_the_subscribers_see_the_same_retry_events(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    hooked: list[RetryEvent] = []
    endpoint = Endpoint(clock)
    endpoint.down.add("/a")
    policy = limitful.retry(attempts=2, delay=1.0, on_event=hooked.append, clock=clock)

    async with DeferredRetryQueue(endpoint.deliver, policy=policy, name="hooks") as queue:
        queue.subscribe(recorder)
        await queue.submit("/a")
        await clock.advance(1.0)

    assert hooked == recorder.of_type(RetryEvent)
    assert [(type(e).__name__, e.source, e.occurred_at) for e in hooked] == [
        ("AttemptFailed", "hooks", 0.0),
        ("AttemptFailed", "hooks", 1.0),
        ("RetryFinished", "hooks", 1.0),
    ]
    assert [type(e).__name__ for e in recorder.events] == [
        "AttemptFailed",
        "AttemptFailed",
        "RetryFinished",
        "StateChanged",
        "StateChanged",
    ]


async def test_a_listener_sees_the_committed_state_and_may_raise(
    loop_errors: list[dict[str, Any]],
) -> None:
    async def fn() -> None:
        return None

    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry(), max_queued=1)
    seen: list[int] = []
    follow_ups: list[asyncio.Task[str]] = []

    def listener(event: LimitfulEvent) -> None:
        if isinstance(event, RetryFinished):
            seen.append(queue.snapshot().pending)
            if not follow_ups:
                follow_ups.append(asyncio.create_task(queue.submit()))
            raise LookupError("listener")

    queue.subscribe(listener)
    await queue.submit()
    await settle()
    await queue.aclose()

    assert seen == [0, 0]
    assert len(loop_errors) == 2


async def test_the_jobs_see_the_submitters_context() -> None:
    request: ContextVar[str] = ContextVar("request")
    seen: list[str] = []

    async def fn() -> None:
        seen.append(request.get())

    async with DeferredRetryQueue(fn, policy=limitful.retry()) as queue:
        request.set("req-7")
        await queue.submit()

    assert seen == ["req-7"]


async def test_a_job_that_cannot_be_awaited_runs_once_and_is_reported(
    recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    calls = 0

    def send() -> Any:
        nonlocal calls
        calls += 1

    async with DeferredRetryQueue(send, policy=limitful.retry(delay=0)) as queue:
        queue.subscribe(recorder)
        await queue.submit()

    error = error_of(recorder.of_type(RetryFinished)[0])
    assert isinstance(error, TaskFailedError)
    assert isinstance(error.cause, TypeError)
    assert calls == 1
    assert recorder.of_type(AttemptFailed) == []
    assert [context["exception"] for context in loop_errors] == [error.cause]


async def test_the_queues_own_clock_drives_the_delays(recorder: EventRecorder) -> None:
    policy_clock, queue_clock = ManualClock(), ManualClock(100.0)

    async def fn() -> None:
        raise ConnectionError("down")

    policy = limitful.retry(attempts=2, delay=1.0, clock=policy_clock)
    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=policy, clock=queue_clock)
    queue.subscribe(recorder)
    await queue.submit()
    await queue_clock.advance(1.0)

    assert recorder.of_type(RetryFinished)[0].occurred_at == 101.0
    assert policy_clock.pending_timers == 0
    await queue.aclose()


def test_generated_names_and_given_names() -> None:
    async def fn() -> None:
        return None

    generated: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry())
    named: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry(), name="hooks")

    assert generated.name.startswith("deferred-retry-queue-")
    assert named.name == "hooks"


@pytest.mark.parametrize(
    ("fn", "options", "kind", "named"),
    [
        (3, {}, TypeError, "fn"),
        (None, {"policy": 3}, TypeError, "policy"),
        (None, {"max_queued": 0}, ValueError, "max_queued"),
        (None, {"max_queued": None}, TypeError, "max_queued"),
        (None, {"name": ""}, ValueError, "name"),
    ],
)
def test_bad_construction_is_refused(
    fn: Any, options: dict[str, Any], kind: type[Exception], named: str
) -> None:
    async def valid() -> None:
        return None

    build: Callable[..., object] = DeferredRetryQueue
    target: Callable[[], Awaitable[None]] | Any = valid if fn is None else fn

    with pytest.raises(kind, match=named):
        build(target, **{"policy": limitful.retry(), **options})


async def test_a_queue_belongs_to_one_loop() -> None:
    async def fn() -> None:
        return None

    queue: DeferredRetryQueue[()] = DeferredRetryQueue(fn, policy=limitful.retry())
    await queue.submit()
    await queue.aclose()

    def on_another_loop() -> None:
        asyncio.run(queue.submit())

    with pytest.raises(RuntimeError, match="event loop"):
        await asyncio.to_thread(on_another_loop)


# An exception that cannot describe itself is still the cause that is reported.
async def test_a_failure_with_a_broken_repr_is_reported_as_it_is(
    recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    class UnprintableError(Exception):
        def __repr__(self) -> str:
            raise RuntimeError("repr is broken")

    failure = UnprintableError()

    async def fn() -> None:
        raise failure

    async with DeferredRetryQueue(fn, policy=limitful.retry(on=OSError)) as queue:
        queue.subscribe(recorder)
        job_id = await queue.submit()

    error = error_of(finished(recorder)[job_id])
    assert isinstance(error, TaskFailedError) and error.cause is failure
    assert loop_errors == []


# RD-011: the same for a caller that captures the outcome of a retried submission.
async def test_capture_takes_a_job_failure_with_a_broken_repr() -> None:
    class UnprintableError(Exception):
        def __repr__(self) -> str:
            raise RuntimeError("repr is broken")

    failure = UnprintableError()

    async def fn() -> None:
        raise failure

    outcome = await capture(limitful.retry(on=OSError).run(fn))

    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is failure
