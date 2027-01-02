"""`Probe`: the state of one periodically read value."""

import asyncio
import copy
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Generic, TypeVar

from .._errors import ControllerClosedError, JobCancelledError, LimitfulError
from .._events import ProbeFailed, ProbeRefreshed
from .._outcomes import mark_job_failure
from .._resource import CloseMode, Resource
from .._time import Clock, duration_seconds, optional_seconds
from ._read import Failure, Success, bounded_read
from ._scheduler import Entry, ProbeScheduler, Report, core_of
from ._values import ProbeSnapshot, ProbeValue

T = TypeVar("T")
E = TypeVar("E", bound=LimitfulError)

# The neutral contract asks for "slightly longer than every" and names no number.
_FRESH_FACTOR = 1.5


@dataclass(frozen=True, slots=True)
class _Sample(Generic[T]):
    value: T
    sampled_at: float
    generation: int


@dataclass(frozen=True, slots=True)
class _Ended(Generic[T]):
    started_at: float
    result: Success[T] | Failure


def outcome_copy(error: E) -> E:
    """An unmarked equal of `error`, so each caller owns the outcome it is given.

    A controller that runs `refresh` as its job marks what comes out of it; on a
    shared instance that mark would reach every other caller's `capture`.
    """
    duplicate = copy.copy(error)
    duplicate.__cause__ = error.__cause__
    duplicate.__dict__.pop("_limitful_job_failure", None)
    return duplicate


def _resolve(flight: "asyncio.Future[Report] | None", report: Report) -> None:
    if flight is not None and not flight.done():
        flight.set_result(report)


class Probe(Resource, Generic[T]):
    """Reads a value every so often and keeps the latest successful one.

    `async with` starts the reading and stops it. A failed read keeps the last
    value, which `current()` reports with its age. Reads never overlap.
    """

    def __init__(
        self,
        read: Callable[[], Awaitable[T]],
        /,
        *,
        every: float | timedelta,
        fresh_for: float | timedelta | None = None,
        refresh_timeout: float | timedelta | None = None,
        scheduler: ProbeScheduler | None = None,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        if not callable(read):
            raise TypeError("read must be a function that returns an awaitable")
        interval = duration_seconds(every, "every")
        fresh = optional_seconds(fresh_for, "fresh_for")
        timeout = optional_seconds(refresh_timeout, "refresh_timeout")
        core = core_of(ProbeScheduler(clock=clock) if scheduler is None else scheduler)
        if scheduler is not None and clock is not None and clock is not core.clock:
            raise ValueError(
                "clock differs from the scheduler's clock: give the clock to the "
                "ProbeScheduler and leave it off the Probe"
            )
        super().__init__(kind="probe", name=name, clock=core.clock)
        self._read = read
        self._every = interval
        self._fresh_for = interval * _FRESH_FACTOR if fresh is None else fresh
        self._timeout = interval if timeout is None else timeout
        self._core = core
        self._entry: Entry[_Ended[T]] = Entry(
            start=self._start_read,
            finished=self._read_finished,
            close=self._close_with_scheduler,
            aclose=self.aclose,
        )
        self._started = False
        self._sample: _Sample[T] | None = None
        self._last_attempt_at: float | None = None
        self._last_failure: Exception | None = None
        self._consecutive_failures = 0

    async def refresh(self) -> None:
        """Wait for one read: the one already pending, or a new one.

        Raises what the read raised, `TimedOutError` past `refresh_timeout`, or
        `JobCancelledError` if the probe closes first. Cancelling this call
        stops the waiting, not the read.
        """
        self._bind_loop()
        self._require_open()
        flight = self._core.request(self._entry)
        self._core.pump()
        # Not `shield`: waiting must neither cancel the shared read nor report on it.
        await asyncio.wait((flight,))
        report = flight.result()
        if report.closed:
            raise JobCancelledError("executing", source=self.name)
        error = report.error
        if error is None:
            return
        if report.from_read:
            mark_job_failure(error, source=self.name, job_id=None)
        elif isinstance(error, LimitfulError):
            raise outcome_copy(error)
        raise error

    def current(self) -> ProbeValue[T] | None:
        """The latest successful value, or `None` before the first one."""
        sample = self._sample
        if sample is None:
            return None
        age = max(0.0, self._clock.now() - sample.sampled_at)
        return ProbeValue(
            value=sample.value,
            is_fresh=age <= self._fresh_for,
            sampled_at=sample.sampled_at,
            age=age,
            generation=sample.generation,
        )

    def snapshot(self) -> ProbeSnapshot[T]:
        """The value and the refresh bookkeeping, frozen at this moment."""
        return ProbeSnapshot(
            current=self.current(),
            last_attempt_at=self._last_attempt_at,
            last_failure=self._last_failure,
            consecutive_failures=self._consecutive_failures,
            refreshing=self._entry.task is not None,
        )

    def _require_open(self) -> None:
        if self._state != "running" or self._core.closed:
            raise ControllerClosedError(source=self.name)

    async def _on_enter(self) -> None:
        self._require_open()
        self._started = True
        self._core.request(self._entry)
        self._core.pump()

    def _start_read(self) -> "Coroutine[Any, Any, _Ended[T]]":
        started = self._clock.now()
        self._last_attempt_at = started
        return self._timed_read(started)

    async def _timed_read(self, started: float) -> "_Ended[T]":
        # Under an eager task factory a task starts inside `create_task`; yield so
        # the scheduler has recorded this one before the read can act on the probe.
        await asyncio.sleep(0)
        result = await bounded_read(
            self._read,
            self._clock,
            started + self._timeout,
            source=self.name,
            abandoned=self._record_failure,
        )
        return _Ended(started, result)

    def _read_finished(self, task: "asyncio.Task[_Ended[T]]") -> bool:
        flight, self._entry.flight = self._entry.flight, None
        if task.cancelled():
            # Closed, or the loop is being torn down: then nothing new may start.
            _resolve(flight, Report(closed=True))
            return self._state != "running"
        ended = task.result()
        result = ended.result
        if self._state != "running":
            # Ended just as the probe closed: no publication, but no silent error.
            if isinstance(result, Failure):
                self._record_failure(result.error)
            return True
        if self._started:
            self._core.schedule(self._entry, self._every)
        else:
            self._core.forget(self._entry)
        if isinstance(result, Failure):
            _resolve(flight, Report(result.error, from_read=result.from_read))
            self._record_failure(result.error)
        else:
            _resolve(flight, Report())
            self._publish(result.value, ended.started_at)
        return True

    def _publish(self, value: T, started_at: float) -> None:
        now = self._clock.now()
        generation = 1 if self._sample is None else self._sample.generation + 1
        self._sample = _Sample(value, now, generation)
        self._last_failure = None
        self._consecutive_failures = 0
        if self._hub.has_listeners:
            self._hub.emit(ProbeRefreshed(self.name, now, generation, now - started_at))

    def _record_failure(self, error: Exception) -> None:
        self._last_failure = error
        self._consecutive_failures += 1
        if self._hub.has_listeners:
            self._hub.emit(
                ProbeFailed(self.name, self._clock.now(), error, self._consecutive_failures)
            )

    def _close_with_scheduler(self, mode: CloseMode) -> None:
        if self._state == "running":
            self._start_close(mode)

    def _begin_close(self, mode: CloseMode) -> None:
        self._started = False
        flight, self._entry.flight = self._entry.flight, None
        _resolve(flight, Report(closed=True))
        self._core.remove(self._entry)

    def _escalate_close(self) -> None:
        """Nothing to do: a drain already cancelled the read."""

    async def _wait_closed(self) -> None:
        while (task := self._entry.task) is not None:
            await asyncio.wait((task,))
        await self._core.settle_timers()
