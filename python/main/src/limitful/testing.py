"""Public helpers for testing code that uses Limitful, without real sleeps."""

import asyncio
import heapq
import itertools
import math
from collections.abc import Sized
from fractions import Fraction
from typing import TypeVar

from ._errors import describe
from ._events import LimitfulEvent
from ._redis._fake import FakeRedisAdapter

__all__ = ["EventRecorder", "FakeRedisAdapter", "ManualClock", "settle"]

E = TypeVar("E", bound=LimitfulEvent)

# A deadline built from float sums can land a few representable steps past the
# target. Near zero the floor applies; at large times the step size does.
_ROUNDING = 1e-9
_ROUNDING_ULPS = 16
_MAX_PASSES = 100_000
_BLIND_PASSES = 100
# How many `settle` calls are in flight on each loop.
_settlers: dict[asyncio.AbstractEventLoop, int] = {}


def _ready_queue(loop: asyncio.AbstractEventLoop) -> Sized | None:
    # asyncio has no public "is the loop idle"; loops without this queue are settled blind.
    ready: Sized | None = getattr(loop, "_ready", None)
    return ready


async def settle() -> None:
    """Run every ready task and callback until the loop is idle, without moving time.

    It cannot wait for real I/O or for other threads. On a loop whose ready
    queue cannot be inspected (uvloop) it yields a fixed 100 times instead, so a
    longer chain of wake-ups is left unfinished.
    """
    loop = asyncio.get_running_loop()
    ready = _ready_queue(loop)
    if ready is None:
        for _ in range(_BLIND_PASSES):
            await asyncio.sleep(0)
        return
    _settlers[loop] = _settlers.get(loop, 0) + 1
    try:
        for _ in range(_MAX_PASSES):
            await asyncio.sleep(0)
            # Every other settle in flight keeps one wake-up of its own queued.
            if len(ready) < _settlers[loop]:
                return
        raise RuntimeError("the event loop never became idle; is a task spinning?")
    finally:
        _settlers[loop] -= 1
        if not _settlers[loop]:
            del _settlers[loop]


class ManualClock:
    """A `Clock` whose time moves only when a test calls `advance`."""

    def __init__(self, start: float = 0.0) -> None:
        if not math.isfinite(start):
            raise ValueError(f"start must be a finite number of seconds, got {describe(start)}")
        self._now = float(start)
        # The exact sum of every advance, so that many small steps do not drift.
        self._exact = Fraction(self._now)
        self._advancing = False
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
        timer armed during a wake-up fires in the same call when it is due. One
        clock runs one `advance` at a time.
        """
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError(f"seconds must be zero or more and finite, got {describe(seconds)}")
        if self._advancing:
            raise RuntimeError(
                "advance is already running on this clock: time moves one call at a "
                "time, in order, so await each advance before the next"
            )
        self._advancing = True
        exact = self._exact + Fraction(seconds)
        try:
            await self._advance_to(float(exact))
        except BaseException:
            self._exact = Fraction(self._now)  # time stopped part of the way
            raise
        else:
            self._exact = exact
        finally:
            self._advancing = False

    async def _advance_to(self, target: float) -> None:
        tolerance = max(_ROUNDING, _ROUNDING_ULPS * math.ulp(target))
        await settle()
        while self._sleepers and self._sleepers[0][0] <= target + tolerance:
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
