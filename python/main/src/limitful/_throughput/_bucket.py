"""The token bucket strategy."""

import copy
from dataclasses import dataclass

from ._base import (
    At,
    Journal,
    Plan,
    Ticket,
    TimeGate,
    ceil_div,
    period_ns,
    reached,
    seconds,
    stamp,
)


@dataclass(frozen=True, slots=True)
class _Level:
    units: int
    at: int


class TokenBucketGate(TimeGate):
    """Up to `capacity` stored tokens, refilled steadily at `limit` per `per` seconds."""

    def __init__(
        self,
        limit: int,
        per: float,
        *,
        capacity: int,
        initial_tokens: int | None,
        now: float,
    ) -> None:
        super().__init__()
        self._limit = limit
        self._rate = limit  # tokens refilled per period: the limit, or the effective one
        self._per = period_ns(per, "per")
        self._capacity = capacity
        # The level counts units of 1/per token, so a nanosecond refills `rate`
        # units and no division is ever needed. It may dip one nanosecond below
        # zero after a start inside the tolerance.
        tokens = capacity if initial_tokens is None else initial_tokens
        self._units = tokens * self._per
        self._at = stamp(now)
        self._journal: Journal[int] = Journal()

    @property
    def limit(self) -> int:
        """Tokens refilled per period."""
        return self._limit

    @property
    def per(self) -> float:
        """The refill period in seconds."""
        return seconds(self._per)

    @property
    def capacity(self) -> int:
        """The largest burst."""
        return self._capacity

    @property
    def max_cost(self) -> int:
        """The bucket can never hold more than its capacity."""
        return self._capacity

    def _level(self, now: int) -> _Level:
        refilled = self._units + max(0, now - self._at) * self._rate
        return _Level(min(self._capacity * self._per, refilled), max(self._at, now))

    def ready_at(self, cost: int, now: int) -> int | None:
        """Now, or when the refill has brought the missing tokens."""
        if cost > self._capacity:
            return None
        level = self._level(now)
        missing = cost * self._per - level.units
        return now if missing <= 0 else level.at + ceil_div(missing, self._rate)

    def spend(self, cost: int, at: At) -> Ticket:
        """Take the tokens."""
        level = self._level(at.stamp)
        self._units = level.units - cost * self._per
        self._at = level.at
        return self._journal.push(cost, self._give_back)

    def _give_back(self, cost: int) -> None:
        # Nothing newer was spent, so adding before the refill is applied is
        # exactly as if these tokens had never left.
        self._units += cost * self._per

    def plan(self) -> Plan:
        """A copy with its own undo list."""
        plan = copy.copy(self)
        plan._journal = Journal()
        return plan

    def available(self, now: float) -> int:
        """Whole tokens in the bucket at `now`."""
        return max(0, self._level(reached(now)).units // self._per)

    def update(self, now: float, *, limit: int, per: float, capacity: int | None = None) -> None:
        """Refill at the old rate up to now, then change. No token is created."""
        self._changed()
        period = period_ns(per, "per")
        level = self._level(stamp(now))
        units = level.units * period // self._per
        self._limit = self._rate = limit
        self._per = period
        self._capacity = self._capacity if capacity is None else capacity
        self._bank(_Level(min(units, self._capacity * period), level.at))

    def set_allowance(self, now: float, allowance: int) -> None:
        """Refill at `allowance` per period from now. Stored tokens stay."""
        if allowance != self._rate:
            self._changed()
            self._bank(self._level(stamp(now)))
            self._rate = allowance

    def _bank(self, level: _Level) -> None:
        self._units, self._at = level.units, level.at
        # The refill up to now is banked, so an older spend is no longer separable
        # from it: a later cancel of one must return nothing.
        self._journal.top = None

    def charge(self, now: float, cost: int) -> None:
        """Count `cost` as spent now, for a gate that replaces another strategy."""
        if cost:
            self.spend(cost, At.of(stamp(now)))
