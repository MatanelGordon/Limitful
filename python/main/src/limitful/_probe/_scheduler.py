"""Due-time scheduling: one timer for any number of probes, and an optional cap.

Everything here is a synchronous step on the event loop. There is no scheduling
loop: one timer task sleeps until the earliest due time and is re-armed whenever
that time changes, so a scheduler with nothing to do has no task at all.
"""

import asyncio
import contextvars
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from functools import partial
from typing import Any, Generic, TypeVar

from .._options import require_int, set_current_job
from .._resource import CloseMode, Resource
from .._time import Clock

R = TypeVar("R")


@dataclass(frozen=True, slots=True)
class Report:
    """How a read ended, as told to the callers of `refresh`."""

    error: Exception | None = None
    from_read: bool = False
    closed: bool = False


class Entry(Generic[R]):
    """One probe's place in a scheduler: when it is due and what is running."""

    __slots__ = ("aclose", "close", "due", "finished", "flight", "start", "task")

    def __init__(
        self,
        *,
        start: Callable[[], Coroutine[Any, Any, R]],
        finished: "Callable[[asyncio.Task[R]], bool]",
        close: Callable[[CloseMode], None],
        aclose: Callable[[], Coroutine[Any, Any, None]],
    ) -> None:
        self.start = start
        # Called when the read's task is done; False means start nothing more.
        self.finished = finished
        self.close = close
        self.aclose = aclose
        self.due: float | None = None
        # Resolves when the requested or running read ends; shared by its callers.
        self.flight: asyncio.Future[Report] | None = None
        self.task: asyncio.Task[R] | None = None


def _job_free_context() -> contextvars.Context:
    """The present context without its job.

    A probe's reads and timers belong to no job, even when a job's `refresh` or
    `aclose` is what created them.
    """
    context = contextvars.copy_context()
    context.run(set_current_job, None)  # type: ignore[arg-type]  # pyright: ignore[reportArgumentType]  # None clears it
    return context


class Core:
    """The mechanics behind a `ProbeScheduler`, driven by its probes."""

    def __init__(self, clock: Clock, limit: int | None, bind: Callable[[], None]) -> None:
        self.clock = clock
        # The scheduler's own loop check: probes of two loops must not share one.
        self._bind = bind
        self.closed = False
        self._limit = limit
        # Dicts for their order: probes due together start in the order they joined.
        self._entries: dict[Entry[Any], None] = {}
        self._ready: dict[Entry[Any], None] = {}
        self._running: set[asyncio.Task[Any]] = set()
        self._timer: tuple[float, asyncio.Task[None]] | None = None
        self._retired: set[asyncio.Task[None]] = set()

    def entries(self) -> "list[Entry[Any]]":
        """The probes that are scheduled, waiting, or being read."""
        return list(self._entries)

    def request(self, entry: "Entry[Any]") -> "asyncio.Future[Report]":
        """Ask for a read as soon as the cap allows; a pending one is shared.

        Call `pump` afterwards.
        """
        self._bind()
        if entry.flight is None:
            entry.flight = asyncio.get_running_loop().create_future()
            entry.due = None
            self._entries[entry] = None
            self._ready[entry] = None
        return entry.flight

    def schedule(self, entry: "Entry[Any]", delay: float) -> None:
        """Make `entry` due `delay` seconds from now. Call `pump` afterwards."""
        entry.due = self.clock.now() + delay

    def forget(self, entry: "Entry[Any]") -> None:
        """Drop `entry` from the schedule. Call `pump` afterwards."""
        entry.due = None
        self._entries.pop(entry, None)
        self._ready.pop(entry, None)

    def remove(self, entry: "Entry[Any]") -> None:
        """Forget `entry` and cancel its running read."""
        self.forget(entry)
        if entry.task is not None:
            entry.task.cancel()
        self.pump()

    def pump(self) -> None:
        """Start what may start now, and arm the timer for the earliest due time."""
        while (
            not self.closed
            and self._ready
            and (self._limit is None or len(self._running) < self._limit)
        ):
            entry = next(iter(self._ready))
            del self._ready[entry]
            context = _job_free_context()
            task = asyncio.get_running_loop().create_task(entry.start(), context=context)
            entry.task = task
            self._running.add(task)
            task.add_done_callback(partial(self._done, entry), context=context)
        self._arm()

    async def drain(self) -> None:
        """Return once no read and no cancelled timer is left."""
        while self._running:
            await asyncio.wait(set(self._running))
        await self.settle_timers()

    async def settle_timers(self) -> None:
        """Return once every cancelled timer task has ended."""
        if self._retired:
            await asyncio.wait(set(self._retired))

    def _done(self, entry: "Entry[Any]", task: "asyncio.Task[Any]") -> None:
        self._running.discard(task)
        entry.task = None
        if entry.finished(task):
            self.pump()

    def _arm(self) -> None:
        dues = [entry.due for entry in self._entries if entry.due is not None]
        earliest = min(dues) if dues and not self.closed else None
        if self._timer is not None:
            deadline, armed = self._timer
            if deadline == earliest:
                return
            self._timer = None
            self._retired.add(armed)
            armed.cancel()
        if earliest is not None:
            context = _job_free_context()
            sleep = self.clock.sleep_until(earliest)
            task = asyncio.get_running_loop().create_task(sleep, context=context)
            self._timer = (earliest, task)
            task.add_done_callback(partial(self._fire, earliest), context=context)

    def _fire(self, deadline: float, task: "asyncio.Task[None]") -> None:
        self._retired.discard(task)
        error = None if task.cancelled() else task.exception()
        if self._timer is None or self._timer[1] is not task:
            return
        self._timer = None
        if task.cancelled():
            return  # the loop is being torn down
        if error is not None:
            # Arming again would spin on a clock that fails at once.
            task.get_loop().call_exception_handler(
                {"message": "a Limitful probe scheduler's clock failed", "exception": error}
            )
            return
        now = max(self.clock.now(), deadline)
        due = [(e.due, e) for e in self._entries if e.due is not None and e.due <= now]
        for _, entry in sorted(due, key=lambda pair: pair[0]):
            self.request(entry)
        self.pump()


class ProbeScheduler(Resource):
    """Shares one timer, and an optional cap on concurrent reads, among probes.

    Closing it closes every probe that is using it. Closing a probe leaves it open.
    """

    def __init__(
        self, *, max_concurrent_refreshes: int | None = None, clock: Clock | None = None
    ) -> None:
        limit = (
            None
            if max_concurrent_refreshes is None
            else require_int(max_concurrent_refreshes, "max_concurrent_refreshes", minimum=1)
        )
        super().__init__(kind="probe-scheduler", clock=clock)
        self._core = Core(self._clock, limit, self._bind_loop)
        self._closed_probes: list[Entry[Any]] = []

    def _begin_close(self, mode: CloseMode) -> None:
        self._core.closed = True
        self._closed_probes = self._core.entries()
        for entry in self._closed_probes:
            entry.close(mode)
        self._core.pump()

    def _escalate_close(self) -> None:
        """Nothing to do: a drain already cancelled every read."""

    async def _wait_closed(self) -> None:
        # Also waits for reads of probes that were closed before the scheduler.
        await self._core.drain()
        for entry in self._closed_probes:
            await entry.aclose()


def core_of(scheduler: object) -> Core:
    """The mechanics a probe drives; not part of the scheduler's public surface."""
    if not isinstance(scheduler, ProbeScheduler):
        raise TypeError(f"scheduler must be a ProbeScheduler, got {type(scheduler).__name__}")
    return scheduler._core  # pyright: ignore[reportPrivateUsage]  # the probe is the scheduler's other half
