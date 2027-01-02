"""Minimum start spacing and smooth pacing: how soon one start may follow another."""

import copy
from dataclasses import dataclass

from ._base import At, Journal, Plan, Ticket, TimeGate, ceil_div, nanoseconds, period_ns


@dataclass(frozen=True, slots=True)
class _Debt:
    """When the next job may start, and the start that set it."""

    until: int | None = None
    last: tuple[int, int] | None = None  # its stamp and cost


class PacingGate(TimeGate):
    """After a start, wait `spacing`, and with `smooth` its share of the period.

    The wait counts from the real start, so a late one never causes a catch-up.
    """

    def __init__(self, *, spacing: float | None, smooth: tuple[int, float] | None) -> None:
        super().__init__()
        self._spacing = 0 if spacing is None else nanoseconds(spacing, "minimum_start_spacing")
        self._smooth = None if smooth is None else (smooth[0], period_ns(smooth[1], "per"))
        self._debt = _Debt()
        self._journal: Journal[_Debt] = Journal()

    @property
    def max_cost(self) -> None:
        """Pacing only delays."""
        return None

    def _gap(self, cost: int) -> int:
        if self._smooth is None:
            return self._spacing
        limit, per = self._smooth
        return max(self._spacing, ceil_div(cost * per, limit))

    def ready_at(self, cost: int, now: int) -> int | None:
        """Now, or when the last start's wait is over."""
        until = self._debt.until
        return now if until is None else max(now, until)

    def spend(self, cost: int, at: At) -> Ticket:
        """Start the wait that this start causes."""
        before = self._debt
        self._debt = _Debt(at.stamp + self._gap(cost), (at.stamp, cost))
        return self._journal.push(before, self._restore)

    def _restore(self, debt: _Debt) -> None:
        self._debt = debt
        self._stretch()

    def _stretch(self) -> None:
        # Under a slower rate the last start owes a longer wait, never a shorter one.
        debt = self._debt
        if debt.last is not None and debt.until is not None:
            at, cost = debt.last
            self._debt = _Debt(max(debt.until, at + self._gap(cost)), debt.last)

    def plan(self) -> Plan:
        """A copy with its own undo list."""
        plan = copy.copy(self)
        plan._journal = Journal()
        return plan

    def retune(self, limit: int, per: float) -> None:
        """Pace later starts at a new rate."""
        self._changed()
        if self._smooth is not None:
            self._smooth = (limit, period_ns(per, "per"))
            self._stretch()
