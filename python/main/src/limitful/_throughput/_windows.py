"""The fixed and sliding window strategies."""

import copy
from collections import deque
from dataclasses import dataclass

from ._base import At, Plan, Ticket, TimeGate, nanoseconds, reached, seconds, stamp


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
        self._per = nanoseconds(per, "per")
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
        period = nanoseconds(per, "per")
        present = reached(now)
        self._settle_staged(present)
        start, length, _ = self._window(present)
        self._staged = _Staged(start + length, limit, period)


@dataclass(slots=True, eq=False)
class _Start:
    at: int
    expires: int
    cost: int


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
        self._per = nanoseconds(per, "per")
        # Oldest first, and `expires` never decreases along it.
        self._log: deque[_Start] = deque()
        self._used = 0
        # Every start expiring by this instant has left the log.
        self._pruned_to: int | None = None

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
        self._pruned_to = now if self._pruned_to is None else max(self._pruned_to, now)

    def spend(self, cost: int, at: At) -> Ticket:
        """Log the start and drop what has left the window."""
        self._prune(at.reached)
        expires = at.stamp + self._per
        if self._log:
            # After `per` was shortened, a new start cannot leave before an older one.
            expires = max(expires, self._log[-1].expires)
        entry = _Start(at.stamp, expires, cost)
        self._log.append(entry)
        self._used += cost
        return _StartTicket(self, entry)

    def forget(self, entry: _Start) -> None:
        """Take back a start that is still in the log."""
        if self._pruned_to is not None and entry.expires <= self._pruned_to:
            return
        self._used -= entry.cost
        entry.cost = 0
        if self._log[-1] is entry:
            self._log.pop()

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
        period = nanoseconds(per, "per")
        self._prune(reached(now))
        self._limit = limit
        self._per = period
        for entry in self._log:
            entry.expires = max(entry.expires, entry.at + period)

    def charge(self, now: float, cost: int) -> None:
        """Count `cost` as spent now, for a gate that replaces another strategy."""
        if cost:
            self.spend(cost, At.of(stamp(now)))
