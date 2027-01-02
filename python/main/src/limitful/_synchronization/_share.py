"""A loose scope's share of a rate: one process's part of the limit, kept by its own meter.

No rate claim is made, so nothing here asks the backend per job. `LooseShare` is
a gate that never refuses: it stands before the throughput gate and brings the
rate up to date with the membership before that gate is asked. Not imported by
the package, which the scheduler itself imports through.
"""

import asyncio
from collections.abc import Callable, Sequence

from .._errors import ControllerClosedError
from .._options import context_without_job
from .._scheduler import Blocked, Dispatcher, Request
from .._scheduler._jobs import Job
from ._types import SynchronizationScope

# Between two looks when a signal brought no new count, so a scope that keeps
# returning cannot spin the loop.
_BACKOFF = 1.0


class LooseShare:
    """Follow the live instance count and report each change through `apply`."""

    def __init__(
        self, scope: SynchronizationScope, *, dispatcher: Callable[[], Dispatcher]
    ) -> None:
        self._scope = scope
        self._dispatcher = dispatcher
        self._watcher: asyncio.Task[None] | None = None
        self.apply: Callable[[], None] = lambda: None
        self.live_instances = max(1, scope.status().live_instances)

    def of(self, limit: int) -> int:
        """This process's part of `limit`, never below one."""
        return max(1, limit // self.live_instances)

    def refresh(self) -> bool:
        """Take the scope's count; true if it changed."""
        status = self._scope.status()
        live = max(1, status.live_instances)
        if status.state != "healthy":
            live = max(live, self.live_instances)  # blind: the share must not grow
        if live == self.live_instances:
            return False
        self.live_instances = live
        self.apply()
        return True

    def check(self, request: Request, now: float) -> Blocked | None:
        # Only for a real job, which proves a running loop; a query may have none.
        if isinstance(request, Job):
            self.refresh()
            if self._watcher is None or self._watcher.done():
                self._watcher = asyncio.get_running_loop().create_task(
                    self._watch(), context=context_without_job()
                )
        return None

    def commit(self, request: Request, now: float) -> None:
        pass

    def release(self, request: Request) -> None:
        pass

    def cancel(self, request: Request) -> None:
        pass

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        return now

    async def aclose(self) -> None:
        """Stop watching. The provider stays open."""
        if self._watcher is not None:
            self._watcher.cancel()
            await asyncio.wait((self._watcher,))

    async def _watch(self) -> None:
        clock = self._dispatcher().clock
        while True:
            before = self.live_instances
            waiting = asyncio.ensure_future(self._scope.wait_changed())
            try:
                await asyncio.sleep(0)  # it registers
                self.refresh()  # a change made before it did
                await waiting
            except ControllerClosedError:
                return  # the share stays as it was
            except Exception:  # backed off below; the next look reads the status
                await clock.sleep_until(clock.now() + _BACKOFF)
            finally:
                waiting.cancel()
            self.refresh()
            self._dispatcher().pump()
            if self.live_instances == before:
                await clock.sleep_until(clock.now() + _BACKOFF)
