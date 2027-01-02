"""Every deadline of one dispatcher, served by at most one sleeping task."""

import asyncio
import contextvars
import heapq
import itertools
from collections.abc import Callable

from .._time import Clock

# Matches the clocks' own tolerance for floating-point noise.
NOISE = 1e-9
# Cancelled entries kept before the heap is rebuilt, so churn cannot grow it.
_SLACK = 32


def _dropped() -> None:
    """What a cancelled timer holds instead of its callback."""


class TimerHandle:
    """One armed callback."""

    __slots__ = ("_timers", "active", "callback", "order", "when")

    def __init__(
        self, timers: "Timers", when: float, order: int, callback: Callable[[], None]
    ) -> None:
        self._timers = timers
        self.when = when
        self.order = order
        self.callback = callback
        self.active = True

    def cancel(self) -> None:
        if self.active:
            self.active = False
            # It stays in the heap for a while, and must not keep its job alive there.
            self.callback = _dropped
            self._timers.discard()


class Timers:
    """Callbacks at clock times, in deadline order and then in arming order."""

    def __init__(self, clock: Clock) -> None:
        self._clock = clock
        self._heap: list[tuple[float, int, TimerHandle]] = []
        self._live = 0
        self._order = itertools.count()
        self._sleeper: asyncio.Task[None] | None = None
        self._armed_at = 0.0
        self._tasks: set[asyncio.Task[None]] = set()
        self._firing = False

    def call_at(self, when: float, callback: Callable[[], None]) -> TimerHandle:
        handle = TimerHandle(self, when, next(self._order), callback)
        heapq.heappush(self._heap, (when, handle.order, handle))
        self._live += 1
        self._rearm()
        return handle

    def discard(self) -> None:
        """A handle was cancelled."""
        self._live -= 1
        if len(self._heap) - self._live > max(self._live, _SLACK):
            self._heap = [entry for entry in self._heap if entry[2].active]
            heapq.heapify(self._heap)
        self._rearm()

    async def aclose(self) -> None:
        """Cancel everything and wait until no timer task is left."""
        for _, _, handle in self._heap:
            handle.active = False
        self._heap.clear()
        self._live = 0
        self._disarm()
        while self._tasks:
            await asyncio.wait(set(self._tasks))

    def _disarm(self) -> None:
        if self._sleeper is not None:
            self._sleeper.cancel()
            self._sleeper = None

    def _rearm(self) -> None:
        if self._firing:
            return
        while self._heap and not self._heap[0][2].active:
            heapq.heappop(self._heap)
        if not self._heap:
            self._disarm()
            return
        when = self._heap[0][0]
        # A sleeper that wakes early is harmless and cheaper than replacing it.
        if self._sleeper is not None and self._armed_at <= when:
            return
        self._disarm()
        self._armed_at = when
        # An empty context: a callback must not run in whichever submitter armed it.
        task = asyncio.get_running_loop().create_task(
            self._sleep(when), context=contextvars.Context()
        )
        self._sleeper = task
        self._tasks.add(task)
        task.add_done_callback(self._ended)

    def _ended(self, task: "asyncio.Task[None]") -> None:
        self._tasks.discard(task)
        if task is not self._sleeper:
            return  # it fired, or `_disarm` let it go
        # It ended without firing: cancelled from outside, or the clock raised.
        self._sleeper = None
        if task.cancelled():
            # Not at once: at loop shutdown the jobs must drop their timers first.
            # After a raising clock the next change arms again, never a hot loop.
            task.get_loop().call_soon(self._rearm)

    async def _sleep(self, when: float) -> None:
        if when <= self._clock.now() + NOISE:
            # An eager task factory runs this inside `create_task`: suspend first,
            # or a due callback would run, or be lost, inside `call_at`.
            await asyncio.sleep(0)
        try:
            await self._clock.sleep_until(when)
        except Exception as error:
            self._report("the clock's sleep_until raised; timeouts no longer fire", error)
            return
        if asyncio.current_task() is not self._sleeper:
            return
        self._sleeper = None
        self._fire()

    def _fire(self) -> None:
        due_at = self._clock.now() + NOISE
        # Entries armed by these callbacks wait for the next wake-up.
        first_new = next(self._order)
        self._firing = True
        try:
            while self._heap:
                when, order, handle = self._heap[0]
                if handle.active and (when > due_at or order > first_new):
                    break
                heapq.heappop(self._heap)
                if not handle.active:
                    continue
                handle.active = False
                self._live -= 1
                try:
                    handle.callback()
                except Exception as error:
                    self._report("a Limitful timer callback raised", error)
        finally:
            self._firing = False
            self._rearm()

    def _report(self, message: str, error: Exception) -> None:
        asyncio.get_running_loop().call_exception_handler({"message": message, "exception": error})
