"""The three strategies, pacing and quota, written again from their definitions.

Exact fractions and brute force over past starts: nothing here is shared with, or
derived from, the gates' arithmetic.
"""

from dataclasses import dataclass
from fractions import Fraction
from math import floor

from limitful import (
    FixedWindow,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
)

Strategy = FixedWindow | SlidingWindow | TokenBucket
Quota = ManualQuota | RefillQuota | ResetQuota
Start = tuple[Fraction, int]  # when, and the cost


def exact(value: object) -> Fraction:
    assert isinstance(value, (int, float, Fraction))
    return Fraction(value)


def balance_at(
    quota: Quota, now: Fraction, starts: list[Start], adjustments: list[tuple[Fraction, int]]
) -> int:
    """The stored allowance at `now`, replayed from activation."""
    balance = quota.credits if isinstance(quota, ResetQuota) else quota.initial_credits
    # A boundary comes before whatever else happens at the same instant.
    moments: list[tuple[Fraction, int, int]] = []
    if not isinstance(quota, ManualQuota):
        every = exact(quota.every)
        moments += [(n * every, 0, 0) for n in range(1, floor(now / every) + 1)]
    moments += [(at, 1, delta) for at, delta in adjustments if at <= now]
    moments += [(at, 2, cost) for at, cost in starts if at <= now]
    for _, kind, amount in sorted(moments, key=lambda moment: moment[:2]):
        if kind == 1:
            balance = max(0, min(quota.capacity, balance + amount))
        elif kind == 2:
            balance -= amount
        elif isinstance(quota, ResetQuota):
            balance = quota.credits
        elif isinstance(quota, RefillQuota):
            balance = min(quota.capacity, balance + quota.credits)
    return balance


@dataclass
class Model:
    """One configuration that never changes; FIFO starts are predicted exactly."""

    limit: int
    per: Fraction
    strategy: Strategy
    spacing: Fraction
    smooth: bool
    quota: Quota | None
    adjustments: list[tuple[Fraction, int]]

    def _bucket(self, now: Fraction, starts: list[Start]) -> tuple[Fraction, Fraction]:
        """The tokens at `now`, and the refill per second."""
        assert isinstance(self.strategy, TokenBucket)
        capacity = self.strategy.capacity
        initial = self.strategy.initial_tokens
        level = Fraction(capacity if initial is None else initial)
        rate = self.limit / self.per
        last = Fraction(0)
        for at, cost in starts:
            level = min(Fraction(capacity), level + (at - last) * rate) - cost
            last = at
        return min(Fraction(capacity), level + (now - last) * rate), rate

    def _gap(self, cost: int) -> Fraction:
        return max(self.spacing, cost * self.per / self.limit if self.smooth else Fraction(0))

    def allows(self, now: Fraction, cost: int, starts: list[Start]) -> bool:
        if isinstance(self.strategy, FixedWindow):
            window = floor(now / self.per)
            used = sum(c for at, c in starts if floor(at / self.per) == window)
            if used + cost > self.limit:
                return False
        elif isinstance(self.strategy, SlidingWindow):
            if sum(c for at, c in starts if at > now - self.per) + cost > self.limit:
                return False
        elif self._bucket(now, starts)[0] < cost:
            return False
        if starts and now < starts[-1][0] + self._gap(starts[-1][1]):
            return False
        return self.quota is None or balance_at(self.quota, now, starts, self.adjustments) >= cost

    def earliest(self, lower: Fraction, cost: int, starts: list[Start]) -> Fraction | None:
        """The first instant from `lower` at which every rule allows `cost`."""
        changes = {lower}
        if isinstance(self.strategy, FixedWindow):
            changes |= {(floor(lower / self.per) + 1) * self.per}
        elif isinstance(self.strategy, SlidingWindow):
            changes |= {at + self.per for at, _ in starts}
        else:
            tokens, rate = self._bucket(lower, starts)
            changes |= {lower + max(Fraction(0), cost - tokens) / rate}
        if starts:
            changes |= {starts[-1][0] + self._gap(starts[-1][1])}
        changes |= {at for at, _ in self.adjustments}
        if self.quota is not None and not isinstance(self.quota, ManualQuota):
            every = exact(self.quota.every)
            first = floor(lower / every) + 1
            changes |= {n * every for n in range(first, first + 200)}
        for now in sorted(change for change in changes if change >= lower):
            if self.allows(now, cost, starts):
                return now
        return None
