"""Public helpers for testing code that uses Limitful, without real sleeps."""

import asyncio
import heapq
import itertools
import math
from collections.abc import Sized
from typing import TypeVar

from ._events import LimitfulEvent

__all__ = ["EventRecorder", "ManualClock", "settle"]

E = TypeVar("E", bound=LimitfulEvent)

# Ten steps of 0.1 add up to just under 1.0; a timer that close is due.
_ROUNDING = 1e-9
_MAX_PASSES = 100_000
_BLIND_PASSES = 100


def _ready_queue(loop: asyncio.AbstractEventLoop) -> Sized | None:
    # asyncio has no public "is the loop idle"; loops without this queue are settled blind.
    ready: Sized | None = getattr(loop, "_ready", None)
    return ready


async def settle() -> None:
    """Run every ready task and callback until the loop is idle, without moving time.

    It cannot wait for real I/O or for other threads.
    """
    ready = _ready_queue(asyncio.get_running_loop())
    if ready is None:
        for _ in range(_BLIND_PASSES):
            await asyncio.sleep(0)
        return
    for _ in range(_MAX_PASSES):
        await asyncio.sleep(0)
        if not len(ready):
            return
    raise RuntimeError("the event loop never became idle; is a task spinning?")


class ManualClock:
    """A `Clock` whose time moves only when a test calls `advance`."""

    def __init__(self, start: float = 0.0) -> None:
        self._now = float(start)
        # (deadline, arm order, future): the order breaks ties.
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []
        self._order = itertools.count()

    @property
    def pending_timers(self) -> int:
        """How many sleepers are waiting, for asserting that none leaked."""
        return sum(not future.done() for _, _, future in self._sleepers)

    def now(self) -> float:
        """The current manual time in seconds."""
        return self._now

    async def sleep_until(self, deadline: float, /) -> None:
        """Wait until `advance` reaches `deadline`."""
        if math.isnan(deadline):
            raise ValueError("deadline must be a number")
        if deadline <= self._now:
            await asyncio.sleep(0)
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        entry = (deadline, next(self._order), future)
        heapq.heappush(self._sleepers, entry)
        try:
            await future
        finally:
            if entry in self._sleepers:
                self._sleepers.remove(entry)
                heapq.heapify(self._sleepers)

    async def advance(self, seconds: float) -> None:
        """Move time forward, firing each due timer in deadline order.

        It settles first, then after every step, and again at the target, so a
        timer armed during a wake-up fires in the same call when it is due.
        """
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError(f"seconds must be zero or more and finite, got {seconds}")
        await settle()
        target = self._now + seconds
        while self._sleepers and self._sleepers[0][0] <= target + _ROUNDING:
            deadline = self._sleepers[0][0]
            self._now = max(self._now, deadline)
            # Timers with one deadline fire together, as on a real loop.
            while self._sleepers and self._sleepers[0][0] == deadline:
                future = heapq.heappop(self._sleepers)[2]
                if not future.done():
                    future.set_result(None)
            await settle()
        self._now = max(self._now, target)
        await settle()


class EventRecorder:
    """A listener that keeps every event it receives."""

    def __init__(self) -> None:
        self._events: list[LimitfulEvent] = []

    @property
    def events(self) -> list[LimitfulEvent]:
        """A copy of the recorded events, oldest first."""
        return list(self._events)

    def __call__(self, event: LimitfulEvent) -> None:
        self._events.append(event)

    def of_type(self, kind: type[E]) -> list[E]:
        """The recorded events that are instances of `kind`."""
        return [event for event in self._events if isinstance(event, kind)]
