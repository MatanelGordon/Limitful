"""`Ok`, `Err`, `capture`, and the mark on an exception that left a job."""

import asyncio
import pickle
from collections.abc import Awaitable, Callable
from dataclasses import FrozenInstanceError, dataclass
from typing import TypeVar

import pytest

from limitful import (
    Err,
    JobCancelledError,
    LimitfulError,
    Ok,
    QueueFullError,
    TaskFailedError,
    TimedOutError,
    capture,
)
from limitful._outcomes import mark_job_failure

T = TypeVar("T")


async def _returns(value: T) -> T:
    await asyncio.sleep(0)
    return value


async def _raises(error: BaseException) -> int:
    await asyncio.sleep(0)
    raise error


async def _submit(
    job: Callable[[], Awaitable[T]], *, source: str = "api", job_id: str = "job-1"
) -> T:
    """What a controller does around a user function, as far as `capture` can tell."""
    try:
        return await job()
    except Exception as error:
        mark_job_failure(error, source=source, job_id=job_id)
        raise


# ER-001: the value form of an outcome is Ok or Err.
async def test_capture_returns_ok_with_the_value() -> None:
    outcome = await capture(_returns(3))

    match outcome:
        case Ok(value=value):
            assert value == 3
        case Err():
            pytest.fail("expected Ok")
    assert outcome == Ok(3)


# ER-001: a library outcome of the awaited submission is Err as it is.
async def test_capture_returns_library_errors_unwrapped() -> None:
    error = QueueFullError(source="api")

    outcome = await capture(_raises(error))

    assert isinstance(outcome, Err)
    assert outcome.error is error


# ER-004: a user-function failure is wrapped as a task-failed library error.
async def test_capture_wraps_a_job_failure() -> None:
    cause = ValueError("boom")

    outcome = await capture(_submit(lambda: _raises(cause), source="api", job_id="job-7"))

    match outcome:
        case Err(error=TaskFailedError() as error):
            # ER-005: the original failure is the cause.
            assert error.cause is cause
            assert error.__cause__ is cause
            assert (error.source, error.job_id) == ("api", "job-7")
        case _:
            pytest.fail(f"unexpected {outcome!r}")


# ER-004: a nested controller's rejection raised inside the job is the job's failure.
async def test_capture_wraps_a_library_error_raised_inside_the_job() -> None:
    nested = QueueFullError(source="fx")

    outcome = await capture(_submit(lambda: _raises(nested), source="pricing"))

    match outcome:
        case Err(error=TaskFailedError(cause=QueueFullError() as dependency)):
            assert dependency is nested
            assert dependency.source == "fx"
        case _:
            pytest.fail(f"unexpected {outcome!r}")


async def test_the_outermost_submission_wins_the_attribution() -> None:
    async def outer() -> object:
        return await _submit(lambda: _raises(ValueError()), source="inner", job_id="job-1")

    outcome = await capture(_submit(outer, source="outer", job_id="job-2"))

    assert isinstance(outcome, Err)
    assert (outcome.error.source, outcome.error.job_id) == ("outer", "job-2")


async def test_the_mark_survives_a_task_boundary() -> None:
    task = asyncio.create_task(_submit(lambda: _raises(QueueFullError())))

    outcome = await capture(task)

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)


async def test_capture_lets_other_errors_propagate() -> None:
    # A programming error at the call is neither a job failure nor a library outcome.
    with pytest.raises(TypeError, match="not a function"):
        await capture(_raises(TypeError("not a function")))


async def test_capture_lets_non_exception_failures_propagate() -> None:
    class Stop(BaseException):
        pass

    with pytest.raises(Stop):
        await capture(_raises(Stop()))


async def test_capture_never_catches_cancellation() -> None:
    gate = asyncio.Event()
    waiting = asyncio.create_task(capture(gate.wait()))
    await asyncio.sleep(0)

    waiting.cancel()

    with pytest.raises(asyncio.CancelledError):
        await waiting


async def test_capture_lets_a_job_raised_cancellation_propagate() -> None:
    with pytest.raises(asyncio.CancelledError):
        await capture(_submit(lambda: _raises(asyncio.CancelledError())))


# ER-002: raising a failed outcome needs an explicit unwrap.
async def test_err_unwrap_raises_what_a_plain_await_would() -> None:
    cause = ValueError("boom")
    failed = await capture(_submit(lambda: _raises(cause)))
    rejected = await capture(_raises(QueueFullError()))
    assert isinstance(failed, Err) and isinstance(rejected, Err)

    with pytest.raises(ValueError) as original:
        failed.unwrap()
    with pytest.raises(QueueFullError) as library:
        rejected.unwrap()

    assert original.value is cause
    assert library.value is rejected.error


def test_ok_unwraps_to_the_value() -> None:
    assert Ok("v").unwrap() == "v"


def test_outcomes_are_frozen_values() -> None:
    with pytest.raises(FrozenInstanceError):
        Ok(1).value = 2  # type: ignore[misc]  # proving it is frozen
    with pytest.raises(FrozenInstanceError):
        Err(QueueFullError()).error = TimedOutError("execution")  # type: ignore[misc]  # frozen


def test_err_matches_with_nested_patterns() -> None:
    match Err(JobCancelledError("queued")):
        case Err(error=JobCancelledError(stage="queued")):
            matched = True
        case _:
            matched = False

    assert matched


async def test_marking_does_not_change_what_the_caller_sees() -> None:
    error = ValueError("boom")
    before = (str(error), repr(error), error.args, error.__cause__, error.__context__)

    mark_job_failure(error, source="api", job_id="job-1")

    assert (str(error), repr(error), error.args, error.__cause__, error.__context__) == before
    assert str(pickle.loads(pickle.dumps(error))) == "boom"


async def test_marking_works_on_an_exception_that_forbids_assignment() -> None:
    @dataclass(frozen=True)
    class FrozenError(Exception):
        code: int

    error = FrozenError(5)

    outcome = await capture(_submit(lambda: _raises(error)))

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is error


async def test_an_unmarked_library_error_is_not_wrapped_by_name() -> None:
    class TaskLookalikeError(LimitfulError):
        pass

    outcome = await capture(_raises(TaskLookalikeError()))

    assert isinstance(outcome, Err)
    assert type(outcome.error) is TaskLookalikeError
