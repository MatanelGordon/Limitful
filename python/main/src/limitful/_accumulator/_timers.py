"""Timers on the injected clock, armed only while something is waiting for them."""

import asyncio
from collections import OrderedDict
from collections.abc import Callable, Coroutine
from typing import Any, Generic, TypeVar

from .._time import Clock

K = TypeVar("K")

# Ten steps of 0.1 add up to just under 1.0; a deadline that close is due.
_ROUNDING = 1e-9

Spawn = Callable[[Coroutine[Any, Any, None]], "asyncio.Task[None]"]


class Timer:
    """One re-armable deadline that calls `fire` when the clock reaches it."""

    def __init__(self, clock: Clock, spawn: Spawn, fire: Callable[[], None]) -> None:
        self._clock = clock
        self._spawn = spawn
        self._fire = fire
        self._deadline = 0.0
        self._task: asyncio.Task[None] | None = None

    def arm(self, deadline: float) -> None:
        """Fire at `deadline`, replacing any earlier arming."""
        if self._task is not None and self._deadline == deadline:
            return
        self.cancel()
        self._deadline = deadline
        self._task = self._spawn(self._run(deadline))

    def cancel(self) -> None:
        """Disarm. Nothing fires afterwards."""
        task, self._task = self._task, None
        if task is not None:
            task.cancel()

    async def _run(self, deadline: float) -> None:
        await self._clock.sleep_until(deadline)
        # Cleared first, so `fire` can arm again without cancelling this task.
        self._task = None
        self._fire()


class Deadlines(Generic[K]):
    """Entries that expire a fixed time after they are added, sharing one timer."""

    def __init__(
        self,
        clock: Clock,
        spawn: Spawn,
        seconds: float,
        expire: Callable[[list[K]], None],
    ) -> None:
        self._clock = clock
        self._seconds = seconds
        self._expire = expire
        # Added in time order with one duration, so the first entry expires first.
        self._entries: OrderedDict[K, float] = OrderedDict()
        self._timer = Timer(clock, spawn, self._fire)

    def add(self, key: K) -> None:
        """Start the countdown of `key`."""
        self._entries[key] = self._clock.now() + self._seconds
        if len(self._entries) == 1:
            self._timer.arm(self._entries[key])

    def discard(self, key: K) -> None:
        """Stop the countdown of `key`, if it has one."""
        if self._entries.pop(key, None) is not None and not self._entries:
            self._timer.cancel()

    def _fire(self) -> None:
        now = self._clock.now() + _ROUNDING
        due: list[K] = []
        while self._entries:
            key = next(iter(self._entries))
            if self._entries[key] > now:
                break
            del self._entries[key]
            due.append(key)
        if self._entries:
            self._timer.arm(next(iter(self._entries.values())))
        if due:
            self._expire(due)
