"""Which failures are retried: D-250's default, `on=`, `classify=`, and what is terminal."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest

import limitful
from limitful import (
    AlreadyQueuedError,
    ContractViolationError,
    ControllerClosedError,
    DeadlineUnreachableError,
    GroupCapacityReachedError,
    GroupResolutionError,
    InvalidJobOptionsError,
    JobCancelledError,
    LimitfulError,
    OutcomeClass,
    OverweightItemError,
    QueueFullError,
    RejectedError,
    RetryContext,
    RetryEvent,
    RetryExhaustedError,
    TaskFailedError,
    TimedOutError,
    UnmatchedGroupError,
    WaitingRoomFullError,
)


class Stop(BaseException):
    """A BaseException that is not an Exception."""


def transient(error: Exception, context: RetryContext) -> OutcomeClass:
    return "transient-failure"


def always_raising(
    make: Callable[[], BaseException],
) -> tuple[Callable[[], Awaitable[None]], list[int]]:
    calls: list[int] = []

    async def fn() -> None:
        calls.append(1)
        raise make()

    return fn, calls


def nested_exhaustion() -> RetryExhaustedError:
    return RetryExhaustedError("inner", [ConnectionError("inner")])


RETRIED_BY_DEFAULT: dict[str, Callable[[], Exception]] = {
    "ValueError": lambda: ValueError("v"),
    "TypeError": lambda: TypeError("t"),
    "KeyError": lambda: KeyError("k"),
    "OSError": lambda: OSError("o"),
    "ConnectionError": lambda: ConnectionError("c"),
    "TimeoutError": lambda: TimeoutError("a dependency's own timeout"),
    "ExceptionGroup": lambda: ExceptionGroup("g", [ValueError("v")]),
    "LimitfulError": LimitfulError,
    "ContractViolationError": ContractViolationError,
    "GroupResolutionError": lambda: GroupResolutionError("g"),
    "TaskFailedError": lambda: TaskFailedError(ValueError("v")),
}

NOT_BY_DEFAULT: dict[str, Callable[[], Exception]] = {
    "RejectedError": RejectedError,
    "QueueFullError": QueueFullError,
    "WaitingRoomFullError": WaitingRoomFullError,
    "DeadlineUnreachableError": DeadlineUnreachableError,
    "AlreadyQueuedError": lambda: AlreadyQueuedError("k"),
    "GroupCapacityReachedError": GroupCapacityReachedError,
    "UnmatchedGroupError": lambda: UnmatchedGroupError("g"),
    "OverweightItemError": lambda: OverweightItemError(2, 1),
    "TimedOutError(pre-admission)": lambda: TimedOutError("pre-admission"),
    "TimedOutError(queue-wait)": lambda: TimedOutError("queue-wait"),
    "TimedOutError(execution)": lambda: TimedOutError("execution"),
    "RetryExhaustedError": nested_exhaustion,
    "a group holding a refusal": lambda: ExceptionGroup(
        "g", [ValueError("v"), ExceptionGroup("h", [QueueFullError()])]
    ),
}

ALWAYS_TERMINAL: dict[str, Callable[[], Exception]] = {
    "JobCancelledError(pre-admission)": lambda: JobCancelledError("pre-admission"),
    "JobCancelledError(queued)": lambda: JobCancelledError("queued"),
    "JobCancelledError(executing)": lambda: JobCancelledError("executing"),
    "ControllerClosedError": ControllerClosedError,
    "InvalidJobOptionsError": lambda: InvalidJobOptionsError("bad"),
    "a group holding a cancelled job": lambda: ExceptionGroup(
        "g", [ValueError("v"), ExceptionGroup("h", [JobCancelledError("queued")])]
    ),
}

NOT_AN_EXCEPTION: dict[str, Callable[[], BaseException]] = {
    "CancelledError": asyncio.CancelledError,
    "KeyboardInterrupt": KeyboardInterrupt,
    "SystemExit": SystemExit,
    "GeneratorExit": GeneratorExit,
    "a BaseException": Stop,
    "BaseExceptionGroup": lambda: BaseExceptionGroup("g", [Stop()]),
}


# RD-004: with no predicate, every ordinary failure is retried.
# D-250: there is no list of programmer errors.
@pytest.mark.parametrize("make", RETRIED_BY_DEFAULT.values(), ids=RETRIED_BY_DEFAULT.keys())
async def test_retried_by_default(make: Callable[[], Exception]) -> None:
    fn, calls = always_raising(make)

    with pytest.raises(RetryExhaustedError) as info:
        await limitful.retry(delay=0).run(fn)

    assert len(calls) == 3
    assert len(info.value.exceptions) == 3


# D-250: refusals, timeouts and a nested exhaustion are not retried by default.
@pytest.mark.parametrize("make", NOT_BY_DEFAULT.values(), ids=NOT_BY_DEFAULT.keys())
async def test_not_retried_by_default(make: Callable[[], Exception]) -> None:
    original = make()
    fn, calls = always_raising(lambda: original)

    with pytest.raises(type(original)) as info:
        await limitful.retry(delay=0).run(fn)

    assert info.value is original
    assert len(calls) == 1


# D-250: naming one of them in `on=` does not opt it in.
@pytest.mark.parametrize("make", NOT_BY_DEFAULT.values(), ids=NOT_BY_DEFAULT.keys())
async def test_on_cannot_opt_them_in(make: Callable[[], Exception]) -> None:
    original = make()
    fn, calls = always_raising(lambda: original)

    with pytest.raises(type(original)):
        await limitful.retry(delay=0, on=type(original)).run(fn)

    assert len(calls) == 1


# D-250: a classifier may opt them in.
@pytest.mark.parametrize("make", NOT_BY_DEFAULT.values(), ids=NOT_BY_DEFAULT.keys())
async def test_classify_can_opt_them_in(make: Callable[[], Exception]) -> None:
    fn, calls = always_raising(make)

    with pytest.raises(RetryExhaustedError):
        await limitful.retry(delay=0, classify=transient).run(fn)

    assert len(calls) == 3


# RD-008: a predicate that says yes to everything does not retry a cancellation.
@pytest.mark.parametrize("make", ALWAYS_TERMINAL.values(), ids=ALWAYS_TERMINAL.keys())
async def test_always_terminal_whatever_the_options_say(make: Callable[[], Exception]) -> None:
    original = make()
    fn, calls = always_raising(lambda: original)
    asked: list[Exception] = []
    events: list[RetryEvent] = []

    def classify(error: Exception, context: RetryContext) -> OutcomeClass:
        asked.append(error)
        return "transient-failure"

    policy = limitful.retry(delay=0, on=Exception, classify=classify, on_event=events.append)

    with pytest.raises(type(original)) as info:
        await policy.run(fn)

    assert info.value is original
    assert len(calls) == 1
    assert asked == [] and events == []


# RD-008: anything that is not an Exception passes straight through.
@pytest.mark.parametrize("make", NOT_AN_EXCEPTION.values(), ids=NOT_AN_EXCEPTION.keys())
async def test_a_base_exception_is_never_retried(make: Callable[[], BaseException]) -> None:
    original = make()
    fn, calls = always_raising(lambda: original)
    events: list[RetryEvent] = []

    policy = limitful.retry(delay=0, classify=transient, on_event=events.append)

    with pytest.raises(type(original)) as info:
        await policy.run(fn)

    assert info.value is original
    assert len(calls) == 1 and events == []


async def test_a_terminal_error_after_failures_notes_the_earlier_ones() -> None:
    errors: list[Exception] = [ConnectionError("first"), ControllerClosedError()]

    async def fn() -> None:
        raise errors.pop(0)

    with pytest.raises(ControllerClosedError) as info:
        await limitful.retry(delay=0).run(fn)

    assert info.value.__notes__ == ["attempt 1 failed: ConnectionError('first')"]


@pytest.mark.parametrize("verdict", ["throttled", "overloaded", "transient-failure"])
async def test_a_retryable_class_retries(verdict: OutcomeClass) -> None:
    fn, calls = always_raising(lambda: ValueError("v"))

    with pytest.raises(RetryExhaustedError):
        await limitful.retry(delay=0, classify=lambda *_: verdict).run(fn)

    assert len(calls) == 3


# RD-009: a predicate that declines stops at once.
@pytest.mark.parametrize("verdict", ["caller-error", "ignore", "success"])
async def test_a_stopping_class_raises_the_failure_unchanged(verdict: OutcomeClass) -> None:
    original = ValueError("v")
    fn, calls = always_raising(lambda: original)

    with pytest.raises(ValueError) as info:
        await limitful.retry(delay=0, classify=lambda *_: verdict).run(fn)

    assert info.value is original
    assert len(calls) == 1


# RD-009: declining later keeps the errors gathered so far, as notes (PY-009).
async def test_declining_after_failures_notes_the_earlier_attempts() -> None:
    errors: list[Exception] = [
        ConnectionError("first"),
        ConnectionError("second"),
        PermissionError("no"),
    ]
    last = errors[2]

    async def fn() -> None:
        raise errors.pop(0)

    def classify(error: Exception, context: RetryContext) -> OutcomeClass:
        return "caller-error" if isinstance(error, PermissionError) else "transient-failure"

    with pytest.raises(PermissionError) as info:
        await limitful.retry(attempts=5, delay=0, classify=classify).run(fn)

    assert info.value is last
    assert info.value.__notes__ == [
        "attempt 1 failed: ConnectionError('first')",
        "attempt 2 failed: ConnectionError('second')",
    ]


# RD-009: a declined failure on the last attempt is still raised unchanged.
async def test_a_declined_last_attempt_is_not_aggregated() -> None:
    errors: list[Exception] = [ConnectionError("first"), PermissionError("no")]

    async def fn() -> None:
        raise errors.pop(0)

    with pytest.raises(PermissionError):
        await limitful.retry(attempts=2, delay=0, on=ConnectionError).run(fn)


async def test_on_limits_what_is_eligible_and_classify_is_not_asked() -> None:
    asked: list[Exception] = []

    def classify(error: Exception, context: RetryContext) -> OutcomeClass:
        asked.append(error)
        return "transient-failure"

    fn, calls = always_raising(lambda: ValueError("v"))

    with pytest.raises(ValueError):
        await limitful.retry(delay=0, on=ConnectionError, classify=classify).run(fn)

    assert len(calls) == 1 and asked == []


async def test_on_takes_a_tuple_and_matches_subclasses() -> None:
    errors: list[Exception] = [ConnectionResetError("1"), KeyError("2"), IndexError("3")]

    async def fn() -> None:
        raise errors.pop(0)

    with pytest.raises(IndexError):
        await limitful.retry(attempts=9, delay=0, on=(ConnectionError, KeyError)).run(fn)

    assert errors == []


async def test_a_raising_classify_reaches_the_caller() -> None:
    original = ValueError("v")
    fn, calls = always_raising(lambda: original)

    def broken(error: Exception, context: RetryContext) -> OutcomeClass:
        raise LookupError("classify is broken")

    with pytest.raises(LookupError, match="classify is broken") as info:
        await limitful.retry(delay=0, classify=broken).run(fn)

    assert info.value.__context__ is original
    assert len(calls) == 1


@pytest.mark.parametrize("verdict", ["retry", None, True])
async def test_classify_must_return_an_outcome_class(verdict: Any) -> None:
    fn, calls = always_raising(lambda: ValueError("v"))

    with pytest.raises(ValueError, match="classify"):
        await limitful.retry(delay=0, classify=lambda *_: verdict).run(fn)

    assert len(calls) == 1
