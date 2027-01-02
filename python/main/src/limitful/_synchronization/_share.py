"""A loose scope's share of a rate: one process's part of the limit, kept by its own meter.

No rate claim is made, so nothing here asks the backend per job. `LooseShare`
stands before the throughput gate and brings the rate up to date with the
membership before that gate is asked. That gate cannot hold less than one credit
per period, so where the share is below a job's cost this one keeps the rate:

- A scope with `local_share(limit)` says which instances get the credits. One
  with a share of zero starts nothing until the membership changes.
- A scope that reports only a count, with more instances than the limit, lets
  each start one job at a time, `cost * per * live / limit` apart.
- A job whose cost is above the share starts on an empty window, and the next
  start waits `cost * per / share`.

A scope that does not know the membership yet says so with `is_ready()`, and
nothing starts until its `ready()` returns; the scope bounds that wait. A
count-only scope cannot stop every instance from starting its first job at
once. Not imported by the package, which the scheduler itself imports through.
"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence

from .._errors import ControllerClosedError
from .._options import context_without_job
from .._scheduler import TIME_SLACK, Blocked, Dispatcher, Request
from .._scheduler._jobs import Job
from ._types import SynchronizationScope

# Between two looks when a signal brought no new count, so a scope that keeps
# returning cannot spin the loop.
_BACKOFF = 1.0


def reported_share(scope: SynchronizationScope, limit: int) -> int | None:
    """This instance's part of `limit` as the scope counts it, if the scope can say."""
    own: Callable[[int], int] | None = getattr(scope, "local_share", None)
    return None if own is None else own(limit)


def report_watch_failure(scope: SynchronizationScope, error: Exception) -> None:
    """Tell the application that a scope's changes can no longer be watched."""
    asyncio.get_running_loop().call_exception_handler(
        {
            "message": f"wait_changed() of synchronization scope {scope.name!r} failed",
            "exception": error,
        }
    )


class LooseShare:
    """Follow the live instance count and report each change through `apply`."""

    def __init__(
        self,
        scope: SynchronizationScope,
        *,
        dispatcher: Callable[[], Dispatcher],
        rate: Callable[[], tuple[int, float]],
        next_change: Callable[[], float | None],
    ) -> None:
        self._scope = scope
        self._dispatcher = dispatcher
        self._watcher: asyncio.Task[None] | None = None
        # The wait for the first count, and whether it is over.
        self._waiting_ready: asyncio.Task[None] | None = None
        self._ready = False
        self.apply: Callable[[], None] = lambda: None
        self._rate = rate  # the limit in force and the period
        self._next_change = next_change  # when that limit changes by itself
        self.live_instances = max(1, scope.status().live_instances)
        # Whether a failed watch was already reported, until the scope recovers.
        self._watch_reported = False
        self._healthy = True
        # The count and share last looked at.
        self._seen = (self.live_instances, self._part(rate()[0]))
        # When the last job started and what it cost; then the job it came from
        # and what stood there before, until that job ends.
        self._last: tuple[float, int] | None = None
        self._undo: tuple[Request, tuple[float, int] | None] | None = None

    def of(self) -> int:
        """The rate for the throughput gate, which cannot go below one."""
        return max(1, self._part(self._rate()[0]))

    def idle(self) -> bool:
        """Whether the scope gives this process none of the limit."""
        return reported_share(self._scope, self._rate()[0]) == 0

    def _part(self, limit: int) -> int:
        own = reported_share(self._scope, limit)
        return limit // self.live_instances if own is None else own

    def refresh(self) -> bool:
        """Take the scope's count and apply the share; true if the count or share changed."""
        status = self._scope.status()
        live = max(1, status.live_instances)
        healthy = status.state == "healthy"
        if healthy and not self._healthy:
            self._watch_reported = False  # a later failure is a new outage
        self._healthy = healthy
        if not healthy:
            live = max(live, self.live_instances)  # blind: the share must not grow
        self.live_instances = live
        seen = (live, self._part(self._rate()[0]))
        # Every time: `update` may have applied another share than the one last seen.
        self.apply()
        if seen == self._seen:
            return False
        self._seen = seen
        return True

    def check(self, request: Request, now: float) -> Blocked | None:
        # Only a real job proves a running loop; a query may have none.
        if isinstance(request, Job):
            if self._watcher is None or self._watcher.done():
                self._watcher = asyncio.get_running_loop().create_task(
                    self._watch(), context=context_without_job()
                )
            if not self._known():
                self._start_wait()
                return Blocked()  # woken by `_await_ready`
            if self.refresh():
                self._dispatcher().pump()
        elif not self._known():
            self._start_wait()  # a caller may submit only once a query says yes
            return Blocked()
        else:
            self.refresh()
        free = self._free_at()
        change = self._next_change()
        if free is None:
            return Blocked(change)  # else woken by a signal
        if free <= now + TIME_SLACK:
            return None
        return Blocked(free if change is None else min(free, change))

    def commit(self, request: Request, now: float) -> None:
        self._undo = (request, self._last)
        self._last = (now, request.cost)

    def release(self, request: Request) -> None:
        if self._undo is not None and self._undo[0] is request:
            self._undo = None

    def cancel(self, request: Request) -> None:
        if self._undo is not None and self._undo[0] is request:
            self._last, self._undo = self._undo[1], None

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        free = self._free_at() if self._known() else None
        if free is None:
            return None
        at = max(now, free)
        share = self._part(self._rate()[0])
        for job in ahead:
            if job.cost > share:
                at += self._gap(job.cost, share)
        return at

    def _known(self) -> bool:
        """Whether the scope's count is one to start work by."""
        if not self._ready:
            probe: Callable[[], bool] | None = getattr(self._scope, "is_ready", None)
            self._ready = probe is None or probe()
        return self._ready

    def _start_wait(self) -> None:
        """Wait for the scope's first count, if a loop is running to wait on."""
        if self._waiting_ready is None or self._waiting_ready.done():
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return  # a query outside a loop: a later one will start it
            self._waiting_ready = loop.create_task(
                self._await_ready(), context=context_without_job()
            )

    async def _await_ready(self) -> None:
        wait: Callable[[], Awaitable[None]] = getattr(self._scope, "ready")  # noqa: B009
        try:
            await wait()
        except Exception as error:  # the application runs on (D-199), but says why
            asyncio.get_running_loop().call_exception_handler(
                {"message": "a synchronization scope's ready() failed", "exception": error}
            )
        self._ready = True
        self.refresh()
        self._dispatcher().pump()

    def _free_at(self) -> float | None:
        """From when a start is allowed; `None` while the share is none at all."""
        if self.idle():
            return None
        if self._last is None:
            return 0.0
        at, cost = self._last
        share = self._part(self._rate()[0])
        return at if cost <= share else at + self._gap(cost, share)

    def _gap(self, cost: int, share: int) -> float:
        limit, per = self._rate()
        if share:
            return cost * per / share
        return cost * per * self.live_instances / limit

    async def aclose(self) -> None:
        """Stop watching. The provider stays open."""
        tasks = [task for task in (self._watcher, self._waiting_ready) if task is not None]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.wait(tasks)

    async def _watch(self) -> None:
        clock = self._dispatcher().clock
        while True:
            before = self._seen
            waiting = asyncio.ensure_future(self._scope.wait_changed())
            try:
                await asyncio.sleep(0)  # it registers
                # A change made before it did. Pump even if `refresh` reports none:
                # a query may have taken the change, and a query starts no job.
                self.refresh()
                self._dispatcher().pump()
                await waiting
                self._watch_reported = False
            except ControllerClosedError:
                return  # the share stays as it was
            except Exception as error:  # backed off; the next look reads the status
                if not self._watch_reported:
                    self._watch_reported = True
                    report_watch_failure(self._scope, error)
                await clock.sleep_until(clock.now() + _BACKOFF)
            finally:
                waiting.cancel()
            self.refresh()
            self._dispatcher().pump()
            if self._seen == before:
                await clock.sleep_until(clock.now() + _BACKOFF)
