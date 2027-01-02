"""The stored allowance that sits beside the pace: manual, refill or reset."""

import copy
from dataclasses import dataclass

from .._options import ManualQuota, Quota, RefillQuota, ResetQuota
from .._time import duration_seconds
from ._base import At, Plan, Ticket, TimeGate, ceil_div, period_ns, reached, seconds, stamp


@dataclass(frozen=True, slots=True)
class QuotaSnapshot:
    """The stored allowance at one moment."""

    balance: int
    capacity: int
    next_boundary_in: float | None


def _require_delta(delta: object) -> None:
    if isinstance(delta, bool) or not isinstance(delta, int):
        raise TypeError(f"delta must be an int, got {type(delta).__name__}")


@dataclass(frozen=True, slots=True)
class _QuotaTicket:
    gate: "QuotaGate"
    epoch: tuple[int, int]
    cost: int

    def undo(self) -> None:
        self.gate.pending -= self.cost
        self.gate.give_back(self.epoch, self.cost)

    def seal(self) -> None:
        self.gate.pending -= self.cost


class QuotaGate(TimeGate):
    """A balance that a start draws from, replenished by its quota's rule.

    Boundaries count from activation and are applied when someone asks, so there
    is no timer while idle.
    """

    def __init__(self, quota: Quota, *, now: float) -> None:
        super().__init__()
        self._capacity = quota.capacity
        self._anchor = stamp(now)
        self._index = 0  # boundaries already applied to the balance
        self._clamps = 0  # adjustments that a refund could no longer be added to
        self.pending = 0  # spent by jobs that have not launched or been cancelled
        self._every: int | None = None
        self._amount = 0
        self._reset = False
        if isinstance(quota, ManualQuota):
            self._balance = quota.initial_credits
            return
        name = f"{type(quota).__name__}.every"
        self._every = period_ns(duration_seconds(quota.every, name), name)
        self._amount = quota.credits
        self._reset = isinstance(quota, ResetQuota)
        self._balance = quota.initial_credits if isinstance(quota, RefillQuota) else quota.credits

    @property
    def resets(self) -> bool:
        """Whether each boundary replaces the balance."""
        return self._reset

    @property
    def max_cost(self) -> int:
        """The largest cost a submission may have.

        The capacity, except for a reset quota, where it is `credits`: no reset
        brings more, so a larger job would block the queue. The price is that
        such a job is also refused after a manual top-up that would fit it.
        """
        return self._amount if self._reset else self._capacity

    def _replenished(self, now: int) -> tuple[int, int]:
        """The balance at `now` and the number of boundaries behind it."""
        if self._every is None:
            return self._balance, 0
        index = (now - self._anchor) // self._every
        if index <= self._index:
            return self._balance, self._index
        if self._reset:
            return self._amount, index
        filled = self._balance + (index - self._index) * self._amount
        return min(self._capacity, filled), index

    def ready_at(self, cost: int, now: int) -> int | None:
        """Now, or the boundary that brings enough; `None` if no boundary will."""
        if cost > self._capacity:
            return None
        balance, index = self._replenished(now)
        if balance >= cost:
            return now
        if self._every is None or (self._reset and cost > self._amount):
            return None
        boundaries = 1 if self._reset else ceil_div(cost - balance, self._amount)
        return self._anchor + (index + boundaries) * self._every

    def spend(self, cost: int, at: At) -> Ticket:
        """Deduct the cost from the replenished balance."""
        balance, self._index = self._replenished(at.reached)
        self._balance = balance - cost
        self.pending += cost
        return _QuotaTicket(self, (self._index, self._clamps), cost)

    def give_back(self, epoch: tuple[int, int], cost: int) -> None:
        """Refund a spend unless the balance was replenished or clamped since."""
        if epoch == (self._index, self._clamps):
            self._balance = min(self._capacity, self._balance + cost)

    def plan(self) -> Plan:
        """A copy of the balance."""
        return copy.copy(self)

    def adjust(self, delta: int, *, now: float) -> int:
        """Add `delta` credits, kept between zero and the capacity; return the balance."""
        _require_delta(delta)
        self._changed()
        balance, self._index = self._replenished(reached(now))
        wanted = balance + delta
        self._balance = max(0, min(self._capacity, wanted))
        # Clamped, or it would have been had the pending spends never happened.
        if self._balance != wanted or (delta > 0 and wanted + self.pending > self._capacity):
            self._clamps += 1
        return self._balance

    def snapshot(self, now: float) -> QuotaSnapshot:
        """Balance, capacity and the time to the next boundary."""
        balance, index = self._replenished(reached(now))
        until = None
        if self._every is not None:
            until = seconds(max(0, self._anchor + (index + 1) * self._every - stamp(now)))
        return QuotaSnapshot(balance, self._capacity, until)


def require_quota(quota: object) -> Quota:
    """`quota` if it is one of the three quota options."""
    if not isinstance(quota, Quota):
        raise TypeError(
            "quota must be ManualQuota(...), RefillQuota(...), ResetQuota(...) or None, "
            f"got {quota!r}"
        )
    return quota
