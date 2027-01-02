"""`Ok`, `Err`, `capture`, and the mark that says an exception left a job.

How to use this from a utility
------------------------------
A utility that runs a user function (a controller, an accumulator,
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
- A nested utility has already marked; marking again adds its stamp, and the
  outermost submission wins.
- A utility that runs the user's function in a task of its own adopts the stamp
  in the caller's task before re-raising (`adopt_job_failure`).
- `limitful.retry` is a transparent wrapper, not a submission: it marks an
  exception only if it is neither marked already (`is_job_failure`) nor a
  `LimitfulError`, so a `QueueFullError` from a wrapped call stays
  `Err(QueueFullError)`.
- A library-made outcome delivered to more than one caller (a shared job's
  timeout or cancellation, one refused batch reaching many items, a shared read
  cancelled at close) is a new instance per caller: use `outcome_copy`.
  Otherwise one caller's outer controller marks the shared object and every
  other caller's `capture` reports a false `TaskFailedError`.

`capture` takes the provenance from, in this order:

1. the stamp of the awaited object, when that is a task that stamped;
2. the stamp made in the task it runs in, which it uses up. A stamp left there
   before this call (by a plain `await` that caught the error) gives way when a
   newer one was made inside the call, here or in a task started under it;
3. otherwise the last stamp, without its `job_id` if the same source also
   stamped a different one: a wrong id is worse than none.

The mark is a private attribute on the exception object. It changes nothing
else about it: type, `args`, `str`, `__cause__` and `__context__` stay as they
were, so a plain `await` behaves as if there were no mark.
"""

import asyncio
import copy
import itertools
from collections.abc import Awaitable
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Generic, Never, TypeVar
from weakref import WeakKeyDictionary

from ._errors import LimitfulError, TaskFailedError

T = TypeVar("T")
E = TypeVar("E", bound=LimitfulError)

_JOB_FAILURE = "_limitful_job_failure"
# (source, job_id) of one submission an exception left.
_Origin = tuple[str, str | None]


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


_capture_calls = itertools.count()
# The `capture` calls around the running code, which tasks started under them
# inherit. Bounded, so a chain of tasks started from inside one cannot grow it.
_captures: ContextVar[tuple[int, ...]] = ContextVar("limitful_captures", default=())
_CAPTURE_DEPTH = 8


class _JobFailureMark:
    """The submissions one exception object has left."""

    __slots__ = ("_ambiguous", "_by_task", "_ids", "_last", "_last_inside")

    def __init__(
        self,
        ids: dict[str, str | None] | None = None,
        ambiguous: set[str] | None = None,
        last: _Origin = ("", None),
    ) -> None:
        self._ids = dict(ids or {})
        self._ambiguous = set(ambiguous or ())
        self._last = last
        # The captures that surrounded the last stamp, and those around each task's.
        self._last_inside: tuple[int, ...] = ()
        self._by_task: WeakKeyDictionary[asyncio.Task[Any], tuple[_Origin, tuple[int, ...]]]
        # Weak, so a mark on a long-lived exception keeps no finished task alive.
        self._by_task = WeakKeyDictionary()

    def add(self, origin: _Origin, task: "asyncio.Task[Any] | None") -> None:
        source, job_id = origin
        if self._ids.setdefault(source, job_id) != job_id:
            self._ambiguous.add(source)
        self._stamp(origin, task)

    def _stamp(self, origin: _Origin, task: "asyncio.Task[Any] | None") -> None:
        self._last = origin
        self._last_inside = _captures.get()
        if task is not None:
            self._by_task[task] = (origin, self._last_inside)

    def adopt(self, made_by: "asyncio.Task[Any]", task: "asyncio.Task[Any] | None") -> None:
        theirs = self._by_task.pop(made_by, None)
        if theirs is not None:
            # It is now on its way to this caller, which makes it the latest one.
            self._stamp(theirs[0], task)

    def take(
        self, task: "asyncio.Task[Any] | None", awaited: "asyncio.Task[Any] | None", call: int
    ) -> _Origin:
        """The provenance for the `capture` numbered `call`, running in `task`."""
        own = None if task is None else self._by_task.pop(task, None)
        if awaited is not None:
            theirs = self._by_task.get(awaited)
            if theirs is not None:
                return theirs[0]
        # One made before this call gives way to a newer one made inside it.
        if own is not None and (call in own[1] or call not in self._last_inside):
            return own[0]
        source, job_id = self._last
        return source, None if source in self._ambiguous else job_id

    def __reduce__(self) -> tuple[Any, ...]:
        # Tasks cannot be pickled or copied; the rest of the record can.
        return (_JobFailureMark, (self._ids, self._ambiguous, self._last))


def _current_task() -> "asyncio.Task[Any] | None":
    try:
        return asyncio.current_task()
    except RuntimeError:  # no running loop
        return None


def mark_job_failure(error: BaseException, *, source: str, job_id: str | None) -> None:
    """Record on `error` that it left a job of `source`."""
    mark = error.__dict__.get(_JOB_FAILURE)
    if not isinstance(mark, _JobFailureMark):
        mark = _JobFailureMark()
        # object.__setattr__ also works on frozen dataclass exceptions.
        object.__setattr__(error, _JOB_FAILURE, mark)
    mark.add((source, job_id), _current_task())


def is_job_failure(error: BaseException) -> bool:
    """Whether some utility has recorded that `error` left one of its jobs."""
    return isinstance(error.__dict__.get(_JOB_FAILURE), _JobFailureMark)


def adopt_job_failure(error: BaseException, made_by: "asyncio.Task[object]") -> None:
    """Move the stamp that `made_by` put on `error` to the current task.

    For a utility that ran the user's function in the task `made_by`, which has
    ended. Call it in the caller's task before re-raising. Does nothing when
    `made_by` stamped nothing.
    """
    mark = error.__dict__.get(_JOB_FAILURE)
    if isinstance(mark, _JobFailureMark):
        mark.adopt(made_by, _current_task())


def outcome_copy(error: E) -> E:
    """A new, unmarked instance of a library outcome, for one more caller.

    Same class, message, fields, provenance, notes and `__cause__`.
    """
    clone = copy.copy(error)
    clone.__dict__.pop(_JOB_FAILURE, None)
    notes = clone.__dict__.get("__notes__")
    if notes is not None:
        clone.__dict__["__notes__"] = list(notes)
    # `copy` rebuilds the exception but not its chain.
    clone.__cause__ = error.__cause__
    clone.__suppress_context__ = error.__suppress_context__
    return clone


async def capture(awaitable: Awaitable[T]) -> Ok[T] | Err:
    """Await one Limitful call and return its outcome as `Ok` or `Err`.

    A job's own failure becomes `Err(TaskFailedError(cause=...))`. An exception
    that is neither a job's failure nor a `LimitfulError` propagates, and so
    does cancellation.

    The mark lives on the exception object, so one that once left a job and is
    raised again by ordinary code still comes back as `TaskFailedError`.

    An earlier job is named in one situation: this task caught the object from a
    plain `await`, and it then left another task, where either that `await` was
    inside this same call, or the other task was started before this call and is
    awaited through a wrapper instead of being passed to `capture` itself.
    """
    call = next(_capture_calls)
    surrounding = _captures.set((*_captures.get()[1 - _CAPTURE_DEPTH :], call))
    try:
        value = await awaitable
    except Exception as error:
        mark = error.__dict__.get(_JOB_FAILURE)
        if isinstance(mark, _JobFailureMark):
            awaited = awaitable if isinstance(awaitable, asyncio.Task) else None
            source, job_id = mark.take(_current_task(), awaited, call)
            return Err(TaskFailedError(error, source=source, job_id=job_id))
        if isinstance(error, LimitfulError):
            return Err(error)
        raise
    finally:
        _captures.reset(surrounding)
    return Ok(value)
