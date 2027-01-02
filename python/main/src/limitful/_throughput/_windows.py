"""The fixed and sliding window strategies."""

import copy
from collections import deque
from dataclasses import dataclass

from ._base import At, Plan, Ticket, TimeGate, period_ns, reached, seconds, stamp


@dataclass(frozen=True, slots=True)
class _Staged:
    at: int
    limit: int
    per: int


@dataclass(frozen=True, slots=True)
class _WindowTicket:
    gate: "FixedWindowGate"
    start: int
    cost: int

    def undo(self) -> None:
        # Once another window is current, this spend has already been replaced.
        if self.gate.window_start == self.start:
            self.gate.used -= self.cost

    def seal(self) -> None:
        pass


class FixedWindowGate(TimeGate):
    """`limit` credits in each window of `per` seconds, aligned to activation."""

    def __init__(self, limit: int, per: float, *, now: float) -> None:
        super().__init__()
        self._limit = limit
        self._per = period_ns(per, "per")
        self._anchor = stamp(now)
        self._staged: _Staged | None = None
        # The window of the last spend; `used` belongs to it and to no other.
        self.window_start = self._anchor
        self.used = 0

    @property
    def limit(self) -> int:
        """The configured credits per window, a staged change included."""
        return self._staged.limit if self._staged else self._limit

    @property
    def per(self) -> float:
        """The configured window length in seconds, a staged change included."""
        return seconds(self._staged.per if self._staged else self._per)

    def limit_in_force(self, now: float) -> int:
        """The limit of the window running at `now`, before any staged change."""
        return self._window(reached(now))[2]

    @property
    def max_cost(self) -> int:
        """A job is judged against the configured limit."""
        return self.limit

    def _window(self, now: int) -> tuple[int, int, int]:
        """The start, length and limit of the window that holds `now`."""
        # A `now` before the last spend's window is read as that window: going
        # back would forget what it has spent.
        now = max(now, self.window_start)
        anchor, per, limit = self._anchor, self._per, self._limit
        if self._staged is not None and now >= self._staged.at:
            anchor, per, limit = self._staged.at, self._staged.per, self._staged.limit
        return anchor + (now - anchor) // per * per, per, limit

    def _settle_staged(self, now: int) -> None:
        staged = self._staged
        if staged is not None and now >= staged.at:
            self._anchor, self._per, self._limit = staged.at, staged.per, staged.limit
            self._staged = None

    def _used_in(self, start: int) -> int:
        return self.used if start == self.window_start else 0

    def ready_at(self, cost: int, now: int) -> int | None:
        """Now if the window has room, else the next boundary."""
        start, per, limit = self._window(now)
        if cost > limit:
            staged = self._staged
            return staged.at if staged and now < staged.at and cost <= staged.limit else None
        return now if self._used_in(start) + cost <= limit else start + per

    def spend(self, cost: int, at: At) -> Ticket:
        """Charge the window that holds this instant."""
        start, _, _ = self._window(at.reached)
        self._settle_staged(at.reached)
        self.used = self._used_in(start) + cost
        self.window_start = start
        return _WindowTicket(self, start, cost)

    def plan(self) -> Plan:
        """A copy of the counters."""
        return copy.copy(self)

    def available(self, now: float) -> int:
        """Credits left in the window that is running at `now`."""
        start, _, limit = self._window(reached(now))
        return max(0, limit - self._used_in(start))

    def update(self, now: float, *, limit: int, per: float) -> None:
        """Take effect at the end of the running window; that window is not rewritten."""
        period = period_ns(per, "per")
        present = reached(now)
        self._settle_staged(present)
        start, length, _ = self._window(present)
        self._staged = _Staged(start + length, limit, period)


@dataclass(slots=True, eq=False)
class _Start:
    at: int
    expires: int
    cost: int


def _expiry(start: _Start) -> int:
    return start.expires


@dataclass(frozen=True, slots=True)
class _StartTicket:
    gate: "SlidingWindowGate"
    start: _Start

    def undo(self) -> None:
        self.gate.forget(self.start)

    def seal(self) -> None:
        pass


class SlidingWindowGate(TimeGate):
    """`limit` credits in any window of `per` seconds.

    An exact log of the starts still inside the window, so it holds at most
    `limit` entries.
    """

    def __init__(self, limit: int, per: float) -> None:
        super().__init__()
        self._limit = limit
        self._per = period_ns(per, "per")
        # In the order the starts leave the window, which after `per` was
        # shortened is not the order they were made.
        self._log: deque[_Start] = deque()
        self._used = 0
        self._newest = 0  # the latest start time logged

    @property
    def limit(self) -> int:
        """The configured credits per window."""
        return self._limit

    @property
    def per(self) -> float:
        """The configured window length in seconds."""
        return seconds(self._per)

    @property
    def max_cost(self) -> int:
        """No window can hold more than the limit."""
        return self._limit

    def ready_at(self, cost: int, now: int) -> int | None:
        """Now, or when enough of the oldest starts have left the window."""
        if cost > self._limit:
            return None
        excess = self._used + cost - self._limit
        if excess > 0:
            for entry in self._log:
                excess -= entry.cost
                if excess <= 0:
                    return max(now, entry.expires)
        return now

    def _prune(self, now: int) -> None:
        while self._log and self._log[0].expires <= now:
            self._used -= self._log.popleft().cost

    def spend(self, cost: int, at: At) -> Ticket:
        """Log the start and drop what has left the window."""
        self._prune(at.reached)
        # A clock that stepped back must not make this start leave early.
        self._newest = start = max(at.stamp, self._newest) if self._log else at.stamp
        entry = _Start(start, start + self._per, cost)
        position = len(self._log)
        while position and self._log[position - 1].expires > entry.expires:
            position -= 1
        self._log.insert(position, entry)
        self._used += cost
        return _StartTicket(self, entry)

    def forget(self, entry: _Start) -> None:
        """Take back a start, if it is still in the log."""
        try:
            self._log.remove(entry)
        except ValueError:
            return
        self._used -= entry.cost

    def plan(self) -> Plan:
        """A copy of the log; spending never changes the shared entries."""
        plan = copy.copy(self)
        plan._log = deque(self._log)
        return plan

    def available(self, now: float) -> int:
        """Credits free in the window ending at `now`."""
        present = reached(now)
        expired = 0
        for entry in self._log:
            if entry.expires > present:
                break
            expired += entry.cost
        return max(0, self._limit - self._used + expired)

    def update(self, now: float, *, limit: int, per: float) -> None:
        """Apply at once, still counting what the window already holds.

        A start never leaves earlier than it would have before the change.
        """
        period = period_ns(per, "per")
        self._prune(reached(now))
        self._limit = limit
        self._per = period
        for entry in self._log:
            entry.expires = max(entry.expires, entry.at + period)
        self._log = deque(sorted(self._log, key=_expiry))

    def charge(self, now: float, cost: int) -> None:
        """Count `cost` as spent now, for a gate that replaces another strategy."""
        if cost:
            self.spend(cost, At.of(stamp(now)))
