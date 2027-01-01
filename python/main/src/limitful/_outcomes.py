"""`Ok`, `Err`, `capture`, and the mark that says an exception left a job.

How to use this from a utility
------------------------------
A utility that runs a user function (a controller, an accumulator, retry,
`Probe.refresh`) must tell `capture` which exceptions came out of that function:

    try:
        ...  # await the outcome of the user function
    except Exception as error:  # only what the user's function raised
        mark_job_failure(error, source=self.name, job_id=job_id)
        raise

Rules:

- Mark only what the user's function raised. Never mark an outcome the library
  made itself (`QueueFullError`, `TimedOutError`, `JobCancelledError`, ...):
  `capture` returns those as `Err` unchanged.
- Mark in the caller's own frame, immediately before the exception propagates
  to the caller, with no `await` in between. One instance can reach several
  callers (a failed batch, a shared job), and each must stamp its own job id.
- A nested utility has already marked; marking again replaces the provenance,
  so the outermost submission wins.

The mark is a private attribute on the exception object. It changes nothing
else about it: type, `args`, `str`, `__cause__` and `__context__` stay as they
were, so a plain `await` behaves as if there were no mark.
"""

from collections.abc import Awaitable
from dataclasses import dataclass
from typing import Generic, Never, TypeVar

from ._errors import LimitfulError, TaskFailedError

T = TypeVar("T")

_JOB_FAILURE = "_limitful_job_failure"


@dataclass(frozen=True, slots=True)
class Ok(Generic[T]):
    """A successful outcome."""

    value: T

    def unwrap(self) -> T:
        """Return the value."""
        return self.value


@dataclass(frozen=True, slots=True)
class Err:
    """A failed outcome: always a `LimitfulError`."""

    error: LimitfulError

    def unwrap(self) -> Never:
        """Raise what a plain `await` would have raised."""
        if isinstance(self.error, TaskFailedError):
            raise self.error.cause
        raise self.error


def mark_job_failure(error: BaseException, *, source: str, job_id: str | None) -> None:
    """Record on `error` that it left a job of `source`."""
    # object.__setattr__ also works on frozen dataclass exceptions.
    object.__setattr__(error, _JOB_FAILURE, (source, job_id))


async def capture(awaitable: Awaitable[T]) -> Ok[T] | Err:
    """Await one Limitful call and return its outcome as `Ok` or `Err`.

    A job's own failure becomes `Err(TaskFailedError(cause=...))`. An exception
    that is neither a job's failure nor a `LimitfulError` propagates, and so
    does cancellation.
    """
    try:
        value = await awaitable
    except Exception as error:
        origin: tuple[str, str | None] | None = getattr(error, _JOB_FAILURE, None)
        if origin is not None:
            return Err(TaskFailedError(error, source=origin[0], job_id=origin[1]))
        if isinstance(error, LimitfulError):
            return Err(error)
        raise
    return Ok(value)
