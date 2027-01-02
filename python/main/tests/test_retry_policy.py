"""The attempt budget, the decorator and runner shapes, and what exhaustion raises."""

import asyncio
import dataclasses
import functools
import inspect
import pickle
from collections.abc import Awaitable, Callable
from datetime import timedelta
from random import Random
from typing import Any

import pytest

import limitful
from limitful import (
    Err,
    JobCancelledError,
    Ok,
    QueueFullError,
    RetryContext,
    RetryExhaustedError,
    RetryPolicy,
    TaskFailedError,
    capture,
)
from limitful._outcomes import mark_job_failure
from limitful.testing import ManualClock, settle


def failing(*errors: Exception) -> tuple[Callable[[], Awaitable[str]], list[int]]:
    """A function that raises `errors` in turn, then returns "done"."""
    calls: list[int] = []

    async def fn() -> str:
        calls.append(len(calls) + 1)
        if len(calls) <= len(errors):
            raise errors[len(calls) - 1]
        return "done"

    return fn, calls


def notes(error: BaseException) -> list[str]:
    return list(getattr(error, "__notes__", []))


async def finish(task: "asyncio.Task[Any]", clock: ManualClock) -> None:
    """Move time on until `task` ends."""
    for _ in range(100):
        await settle()
        if task.done():
            return
        await clock.advance(1.0)
    raise AssertionError("the call never ended")


# D-249
def test_the_defaults_are_three_attempts_and_a_fixed_tenth_of_a_second() -> None:
    policy = limitful.retry()

    assert (policy.attempts, policy.delay, policy.backoff) == (3, 0.1, None)
    assert (policy.on, policy.classify, policy.on_event) == (Exception, None, None)
    assert (policy.random, policy.clock) == (None, None)


def test_a_backoff_leaves_no_fixed_delay() -> None:
    def backoff(context: RetryContext) -> float:
        return 1.0

    policy = limitful.retry(backoff=backoff)

    assert (policy.delay, policy.backoff) == (None, backoff)


@pytest.mark.parametrize(
    ("options", "kind", "named"),
    [
        ({"attempts": 0}, ValueError, "attempts"),
        ({"attempts": 2.0}, TypeError, "attempts"),
        ({"attempts": True}, TypeError, "attempts"),
        ({"delay": -1}, ValueError, "delay"),
        ({"delay": float("nan")}, ValueError, "delay"),
        ({"delay": float("inf")}, ValueError, "delay"),
        ({"delay": "1"}, TypeError, "delay"),
        ({"delay": 1.0, "backoff": lambda _: 1.0}, ValueError, "delay= or backoff="),
        ({"backoff": 1.0}, TypeError, "backoff"),
        ({"classify": "transient-failure"}, TypeError, "classify"),
        ({"on_event": 3}, TypeError, "on_event"),
        ({"on": BaseException}, TypeError, "on"),
        ({"on": asyncio.CancelledError}, TypeError, "on"),
        ({"on": (ValueError, KeyboardInterrupt)}, TypeError, "on"),
        ({"on": ValueError("x")}, TypeError, "on"),
        ({"on": ()}, ValueError, "on"),
        ({"random": 7}, TypeError, "random"),
    ],
)
def test_a_bad_option_is_refused_at_construction(
    options: dict[str, Any], kind: type[Exception], named: str
) -> None:
    with pytest.raises(kind, match=named):
        limitful.retry(**options)


@pytest.mark.parametrize("name", ["classify", "backoff", "on_event"])
def test_an_async_hook_is_refused(name: str) -> None:
    async def hook(*_: object) -> None:
        return None

    with pytest.raises(TypeError, match=name):
        limitful.retry(**{name: hook})  # type: ignore[call-overload]  # the untyped caller's mistake


class AsyncCall:
    async def __call__(self, *_: object) -> None:
        return None


@pytest.mark.parametrize("name", ["classify", "backoff", "on_event"])
@pytest.mark.parametrize(
    "hook",
    [AsyncCall(), functools.partial(AsyncCall()), functools.partial(AsyncCall().__call__)],
    ids=["object", "partial-of-object", "partial-of-method"],
)
def test_an_object_with_an_async_call_is_refused(name: str, hook: object) -> None:
    with pytest.raises(TypeError, match=name):
        limitful.retry(**{name: hook})  # type: ignore[call-overload]  # the untyped caller's mistake


def test_a_policy_is_a_frozen_value_that_variants_are_derived_from() -> None:
    policy = limitful.retry(attempts=4, delay=0.5, on=ConnectionError)
    variant = dataclasses.replace(policy, attempts=2)

    assert (variant.attempts, variant.delay, variant.on) == (2, 0.5, ConnectionError)
    assert policy.attempts == 4
    assert isinstance(variant, RetryPolicy)
    with pytest.raises(dataclasses.FrozenInstanceError):
        policy.attempts = 9  # type: ignore[misc]  # frozen is the point


def test_replacing_keeps_the_validation() -> None:
    with pytest.raises(ValueError, match="attempts"):
        dataclasses.replace(limitful.retry(), attempts=0)


# The common switch needs no `delay=None`: the default delay is not the user's choice.
def test_replacing_the_default_delay_with_a_backoff_just_works() -> None:
    def backoff(context: RetryContext) -> float:
        return 1.0

    for default in (limitful.retry(), pickle.loads(pickle.dumps(limitful.retry()))):
        switched = dataclasses.replace(default, backoff=backoff)
        assert (switched.delay, switched.backoff) == (None, backoff)
        assert default.delay == 0.1

    back = dataclasses.replace(switched, backoff=None)
    assert (back.delay, back.backoff) == (0.1, None)


@pytest.mark.parametrize(
    "build",
    [
        lambda f: dataclasses.replace(limitful.retry(delay=0.1), backoff=f),
        lambda f: dataclasses.replace(limitful.retry(backoff=f), delay=0.1),
    ],
)
def test_a_delay_the_user_chose_still_conflicts_with_a_backoff(
    build: Callable[[Callable[[RetryContext], float]], RetryPolicy],
) -> None:
    with pytest.raises(ValueError, match="pass the other one as None"):
        build(lambda context: 1.0)


# A plain function would run its side effect once per attempt: "cannot await" is not
# a failure of the call.
@pytest.mark.parametrize("returned", [None, 3, "ok", iter(())])
async def test_a_function_that_returns_no_awaitable_runs_once(returned: object) -> None:
    calls = 0
    events: list[object] = []

    def charge() -> Any:
        nonlocal calls
        calls += 1
        return returned

    policy = limitful.retry(delay=0, on_event=events.append, classify=lambda *_: "throttled")

    with pytest.raises(TypeError, match="async") as info:
        await policy.run(charge)

    assert (calls, events) == (1, [])
    assert not hasattr(info.value, "__notes__")
    with pytest.raises(TypeError, match="async"):
        await capture(policy.run(charge))


async def test_a_plain_function_that_returns_a_coroutine_is_awaited() -> None:
    async def double(value: int) -> int:
        return value * 2

    assert await limitful.retry().run(lambda: double(2)) == 4


# An exception that cannot describe itself must not replace the real failure.
async def test_an_earlier_failure_with_a_broken_repr_does_not_hide_the_last() -> None:
    class UnprintableError(Exception):
        def __repr__(self) -> str:
            raise RuntimeError("repr is broken")

    last = PermissionError("no")
    errors: list[Exception] = [UnprintableError(), last]

    async def fn() -> None:
        raise errors.pop(0)

    with pytest.raises(PermissionError) as info:
        await limitful.retry(delay=0, on=(UnprintableError, ConnectionError)).run(fn)

    assert info.value is last
    assert notes(last) == [f"attempt 1 failed: {UnprintableError.__qualname__}"]


def test_decorating_something_that_cannot_be_called_is_refused() -> None:
    with pytest.raises(TypeError, match="function"):
        limitful.retry()(3)  # type: ignore[arg-type]  # the untyped caller's mistake


async def test_a_decorated_function_keeps_its_name_doc_and_signature() -> None:
    @limitful.retry()
    async def fetch(order_id: str, *, limit: int = 5) -> str:
        """Fetch one order."""
        return f"{order_id}:{limit}"

    assert fetch.__name__ == "fetch"
    assert fetch.__doc__ == "Fetch one order."
    assert list(inspect.signature(fetch).parameters) == ["order_id", "limit"]
    assert inspect.iscoroutinefunction(fetch)
    assert await fetch("a", limit=2) == "a:2"


async def test_a_method_and_a_partial_can_be_retried() -> None:
    class Client:
        @limitful.retry()
        async def get(self, path: str) -> str:
            return path

    async def join(left: str, right: str) -> str:
        return left + right

    assert await Client().get("/a") == "/a"
    assert await limitful.retry()(functools.partial(join, "a"))("b") == "ab"


async def test_run_passes_arguments_through_even_ones_named_like_its_own() -> None:
    async def fn(a: int, *, fn: str, self: str) -> str:
        return f"{a}{fn}{self}"

    assert await limitful.retry().run(fn, 1, fn="f", self="s") == "1fs"


# RD-001: attempts = 3 produces at most three executions in total.
# RD-010: an exhausted budget holds every attempt's error.
async def test_three_attempts_mean_three_executions_and_one_aggregated_error(
    clock: ManualClock,
) -> None:
    errors = [ConnectionError("1"), ValueError("2"), ConnectionError("3")]
    fn, calls = failing(*errors, ConnectionError("never reached"))
    task = asyncio.create_task(limitful.retry(attempts=3, clock=clock).run(fn))

    await finish(task, clock)

    with pytest.raises(RetryExhaustedError) as info:
        task.result()
    assert calls == [1, 2, 3]
    assert list(info.value.exceptions) == errors
    assert info.value.attempts == 3
    assert info.value.last is errors[2]
    assert info.value.source == "retry"
    assert info.value.job_id is None
    assert [notes(error) for error in errors] == [
        ["attempt 1 of 3"],
        ["attempt 2 of 3"],
        ["attempt 3 of 3"],
    ]
    assert info.value.__cause__ is None and info.value.__suppress_context__
    assert clock.pending_timers == 0


# RD-004: with no predicate, every ordinary failure is retried.
# RD-005: a fixed delay needs no predicate.
async def test_a_later_success_is_the_result(clock: ManualClock) -> None:
    fn, calls = failing(ConnectionError("1"), TypeError("2"))
    task = asyncio.create_task(limitful.retry(delay=2.0, clock=clock).run(fn))

    await finish(task, clock)

    assert task.result() == "done"
    assert calls == [1, 2, 3]
    assert clock.now() == 4.0


# RD-002: attempts = 1 executes once and never delays.
async def test_one_attempt_runs_once_and_arms_no_timer(clock: ManualClock) -> None:
    only = ConnectionError("down")
    fn, calls = failing(only)

    with pytest.raises(RetryExhaustedError) as info:
        await limitful.retry(attempts=1, clock=clock).run(fn)

    assert calls == [1]
    assert list(info.value.exceptions) == [only]
    assert info.value.attempts == 1
    assert (clock.now(), clock.pending_timers) == (0.0, 0)


# RD-002: a single attempt whose failure is not eligible is raised unchanged.
async def test_one_attempt_raises_an_ineligible_failure_unchanged() -> None:
    only = KeyError("k")
    fn, _ = failing(only)

    with pytest.raises(KeyError) as info:
        await limitful.retry(attempts=1, on=ConnectionError).run(fn)

    assert info.value is only
    assert notes(only) == []


# RD-003: success on the first attempt incurs no delay and no attempt hook.
async def test_a_first_success_waits_for_nothing_and_runs_no_hook(clock: ManualClock) -> None:
    def never(*_: object) -> Any:
        raise AssertionError("no hook runs on success")

    policy = limitful.retry(classify=never, on_event=never, clock=clock)
    fn, calls = failing()

    assert await policy.run(fn) == "done"
    assert calls == [1]
    assert (clock.now(), clock.pending_timers) == (0.0, 0)


async def test_except_star_reaches_inside_the_aggregate(clock: ManualClock) -> None:
    fn, _ = failing(ConnectionError("1"), ValueError("2"), ConnectionError("3"))
    task = asyncio.create_task(limitful.retry(clock=clock).run(fn))
    await finish(task, clock)
    connection: list[BaseException] = []
    values: list[BaseException] = []

    try:
        task.result()
    except* ConnectionError as group:
        connection.extend(group.exceptions)
        assert isinstance(group, RetryExhaustedError)
        assert group.attempts == 3
    except* ValueError as group:
        values.extend(group.exceptions)

    assert [str(error) for error in connection] == ["1", "3"]
    assert [str(error) for error in values] == ["2"]


async def test_the_aggregate_survives_pickling(clock: ManualClock) -> None:
    fn, _ = failing(ValueError("1"), ValueError("2"))
    task = asyncio.create_task(limitful.retry(attempts=2, clock=clock).run(fn))
    await finish(task, clock)

    copy = pickle.loads(pickle.dumps(task.exception()))

    assert isinstance(copy, RetryExhaustedError)
    assert (copy.attempts, str(copy.last), copy.source) == (2, "2", "retry")


async def test_one_exception_instance_raised_twice_is_kept_twice(clock: ManualClock) -> None:
    shared = ConnectionError("cached")
    fn, _ = failing(shared, shared)
    task = asyncio.create_task(limitful.retry(attempts=2, clock=clock).run(fn))
    await finish(task, clock)

    with pytest.raises(RetryExhaustedError) as info:
        task.result()

    assert list(info.value.exceptions) == [shared, shared]
    assert notes(shared) == ["attempt 1 of 2", "attempt 2 of 2"]


async def test_a_frozen_dataclass_exception_can_be_noted(clock: ManualClock) -> None:
    @dataclasses.dataclass(frozen=True)
    class RefusedError(Exception):
        code: int

    fn, _ = failing(RefusedError(1), RefusedError(2))
    task = asyncio.create_task(limitful.retry(attempts=2, clock=clock).run(fn))
    await finish(task, clock)

    with pytest.raises(RetryExhaustedError) as info:
        task.result()

    assert [notes(error) for error in info.value.exceptions] == [
        ["attempt 1 of 2"],
        ["attempt 2 of 2"],
    ]


# D-247: exhaustion is a Limitful outcome, so `capture` returns it as it is.
async def test_capture_returns_exhaustion_as_it_is(clock: ManualClock) -> None:
    fn, _ = failing(ValueError("1"), ValueError("2"))
    task = asyncio.create_task(capture(limitful.retry(attempts=2, clock=clock).run(fn)))
    await finish(task, clock)

    outcome = task.result()

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, RetryExhaustedError)


# D-247: a failure raised unchanged is the job's own failure.
async def test_capture_wraps_an_unchanged_failure_of_the_function() -> None:
    original = KeyError("k")
    fn, _ = failing(original)

    outcome = await capture(limitful.retry(on=ConnectionError).run(fn))

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is original
    assert (outcome.error.source, outcome.error.job_id) == ("retry", None)


@pytest.mark.parametrize(
    "error",
    [JobCancelledError("queued", source="api"), QueueFullError(source="api")],
)
async def test_capture_leaves_a_limitful_outcome_as_it_is(error: Exception) -> None:
    fn, _ = failing(error)

    outcome = await capture(limitful.retry().run(fn))

    assert isinstance(outcome, Err)
    assert outcome.error is error


# Retry is a wrapper, not a submission: what a utility inside already marked keeps
# that provenance.
async def test_a_failure_marked_inside_keeps_its_source_and_job_id() -> None:
    original = KeyError("k")

    async def inner_controller() -> None:
        mark_job_failure(original, source="api", job_id="job-1")
        raise original

    outcome = await capture(limitful.retry(on=ConnectionError).run(inner_controller))

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert (outcome.error.source, outcome.error.job_id) == ("api", "job-1")


async def test_capture_returns_the_value() -> None:
    fn, _ = failing()

    assert await capture(limitful.retry().run(fn)) == Ok("done")


async def test_a_policy_works_with_its_own_random_and_the_loop_clock() -> None:
    fn, calls = failing(ConnectionError("1"))

    assert await limitful.retry(delay=timedelta(0), random=Random(1)).run(fn) == "done"
    assert calls == [1, 2]


# RD-011: one exception object carries one set of retry notes, the latest.
async def test_a_failure_shared_by_several_callers_is_noted_once() -> None:
    shared = ConnectionError("batch")

    async def caller() -> None:
        failures = [shared, ConnectionError("own"), ConnectionError("own")]

        async def fn() -> None:
            await asyncio.sleep(0)
            raise failures.pop(0)

        with pytest.raises(RetryExhaustedError):
            await limitful.retry(delay=0).run(fn)

    await asyncio.gather(*(caller() for _ in range(5)))

    assert notes(shared) == ["attempt 1 of 3"]


# RD-011: notes do not pile up on a cached exception, and the user's own notes stay.
async def test_notes_on_a_cached_exception_are_replaced() -> None:
    cached = ConnectionError("cached")
    cached.add_note("mine")

    async def fn() -> None:
        raise cached

    for _ in range(20):
        with pytest.raises(RetryExhaustedError):
            await limitful.retry(attempts=2, delay=0).run(fn)

    assert notes(cached) == ["mine", "attempt 1 of 2", "attempt 2 of 2"]

    # A later call that raises it unchanged drops what the earlier one wrote.
    with pytest.raises(ConnectionError):
        await limitful.retry(on=TimeoutError, delay=0).run(fn)

    assert notes(cached) == ["mine"]


# RD-011: the same holds for a failure that is raised unchanged.
async def test_notes_on_an_unchanged_cached_exception_are_replaced() -> None:
    cached = ValueError("cached")
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        if calls % 2:
            raise ConnectionError("first")
        raise cached

    for _ in range(20):
        with pytest.raises(ValueError, match="cached"):
            await limitful.retry(on=ConnectionError, delay=0).run(fn)

    assert notes(cached) == ["attempt 1 failed: ConnectionError('first')"]
