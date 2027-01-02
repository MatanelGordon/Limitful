"""The one gate a throughput controller uses: strategy, pacing and quota together.

One gate, not three, so that an estimate follows all limits at once: a start
delayed by one of them delays the others' schedule too.
"""

from dataclasses import dataclass
from datetime import timedelta

from .._options import FixedWindow, Quota, SlidingWindow, Strategy, TokenBucket, require_int
from .._time import duration_seconds, optional_seconds
from ._base import At, Plan, Ticket, TimeGate, period_ns, reached, seconds, settle, stamp
from ._bucket import TokenBucketGate
from ._pacing import PacingGate
from ._quota import QuotaGate, QuotaSnapshot, require_quota
from ._windows import FixedWindowGate, SlidingWindowGate

_Pace = FixedWindowGate | SlidingWindowGate | TokenBucketGate


def _require_strategy(strategy: object) -> Strategy:
    if not isinstance(strategy, Strategy):
        hint = ""
        if isinstance(strategy, type) and issubclass(strategy, Strategy):
            hint = f"; pass an instance, {strategy.__name__}(...)"
        raise TypeError(
            "strategy must be FixedWindow(), SlidingWindow() or TokenBucket(capacity=...), "
            f"and there is no default, got {strategy!r}{hint}"
        )
    return strategy


def _require_flag(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise TypeError(f"{name} must be a bool, got {type(value).__name__}")
    return value


def _pace(strategy: Strategy, limit: int, per: float, now: float) -> _Pace:
    if isinstance(strategy, FixedWindow):
        return FixedWindowGate(limit, per, now=now)
    if isinstance(strategy, SlidingWindow):
        return SlidingWindowGate(limit, per)
    return TokenBucketGate(
        limit,
        per,
        capacity=strategy.capacity,
        initial_tokens=strategy.initial_tokens,
        now=now,
    )


def _pace_ceiling(strategy: Strategy, limit: int) -> int:
    return strategy.capacity if isinstance(strategy, TokenBucket) else limit


@dataclass(frozen=True, slots=True)
class ThroughputReading:
    """What a controller's snapshot takes from its time limits."""

    limit: int
    per: float
    strategy: Strategy
    limit_in_force: int
    effective_limit: int
    available_credits: int
    next_eligible_in: float | None
    quota: QuotaSnapshot | None


@dataclass(frozen=True, slots=True)
class _Tickets:
    parts: tuple[Ticket, ...]

    def undo(self) -> None:
        for ticket in self.parts:
            ticket.undo()

    def seal(self) -> None:
        for ticket in self.parts:
            ticket.seal()


@dataclass(frozen=True, slots=True)
class _Joint:
    parts: tuple[Plan, ...]

    def ready_at(self, cost: int, now: int) -> int | None:
        latest = now
        for part in self.parts:
            ready = part.ready_at(cost, now)
            if ready is None:
                return None
            latest = max(latest, ready)
        return latest

    def spend(self, cost: int, at: At) -> Ticket:
        return _Tickets(tuple(part.spend(cost, at) for part in self.parts))


class ThroughputGate(TimeGate):
    """Every time limit of one throughput controller. Build it with `build_gate`."""

    def __init__(
        self,
        *,
        strategy: Strategy,
        pace: _Pace,
        pacing: PacingGate | None,
        quota: QuotaGate | None,
    ) -> None:
        super().__init__()
        self._strategy = strategy
        # What a live bucket was started with; a later change cannot apply it.
        self._initial_tokens = (
            strategy.initial_tokens if isinstance(strategy, TokenBucket) else None
        )
        self._pace = pace
        self._pacing = pacing
        self._quota = quota
        self._effective: int | None = None  # set by `set_effective_limit`

    @property
    def limit(self) -> int:
        """The configured credits per period."""
        return self._pace.limit

    def limit_in_force(self, now: float) -> int:
        """The limit that applies at `now`.

        It differs from `limit` while a change to a fixed window waits for the
        next boundary.
        """
        pace = self._pace
        return pace.limit_in_force(now) if isinstance(pace, FixedWindowGate) else pace.limit

    def changes_at(self, now: float) -> float | None:
        """When `limit_in_force` will next change by itself, or `None` if it will not."""
        pace = self._pace
        return pace.changes_at(now) if isinstance(pace, FixedWindowGate) else None

    @property
    def effective_limit(self) -> int:
        """The credits per period that starts are held to: `limit` or less."""
        return self.limit if self._effective is None else self._effective

    def set_effective_limit(self, now: float, n: int) -> None:
        """Hold starts to `n` credits per period, from 1 up to `limit`.

        For a policy that adapts. A reduction applies at once, the running fixed
        window included. It changes the window allowance, the refill rate and
        the smooth gap, and nothing about what may be submitted: a cost above `n`
        starts when the window is empty, or when the bucket holds it. Pump the
        dispatcher afterwards.
        """
        require_int(n, "effective limit", minimum=1)
        if n > self.limit:
            raise ValueError(f"effective limit {n} exceeds the ceiling, limit={self.limit}")
        self._changed()
        self._effective = n
        self._pace.set_allowance(now, n)
        if self._pacing is not None:
            self._pacing.retune(n, self.per)

    @property
    def per(self) -> float:
        """The configured period in seconds."""
        return self._pace.per

    @property
    def strategy(self) -> Strategy:
        """The configured strategy."""
        return self._strategy

    @property
    def max_cost(self) -> int:
        """The largest cost that can ever start."""
        pace = self._pace.max_cost
        return pace if self._quota is None else min(pace, self._quota.max_cost)

    def refusal(self, cost: int) -> str | None:
        """Why `cost` can never start, for the error a submission raises; else `None`."""
        if self._quota is not None and cost > self._quota.max_cost == self.max_cost:
            if self._quota.resets:
                ceiling = f"ResetQuota(credits={self.max_cost}), all that a reset brings"
            else:
                ceiling = f"the quota capacity {self.max_cost}"
        elif cost > self.max_cost:
            if isinstance(self._strategy, TokenBucket):
                ceiling = f"TokenBucket(capacity={self.max_cost})"
            else:
                ceiling = f"limit={self.max_cost} credits per {self.per:g} s"
        else:
            return None
        return f"cost {cost} can never start: it exceeds {ceiling}"

    def _parts(self) -> tuple[TimeGate, ...]:
        return tuple(part for part in (self._pace, self._pacing, self._quota) if part)

    def plan(self) -> Plan:
        """Copies of every limit."""
        return _Joint(tuple(part.plan() for part in self._parts()))

    def ready_at(self, cost: int, now: int) -> int | None:
        """The latest of what the limits say."""
        return _Joint(self._parts()).ready_at(cost, now)

    def spend(self, cost: int, at: At) -> Ticket:
        """Charge every limit."""
        return _Joint(self._parts()).spend(cost, at)

    def available_credits(self, now: float) -> int:
        """Credits the pace has left at `now`; the quota is a separate balance."""
        return self._pace.available(now)

    def next_eligible_in(self, now: float, cost: int = 1) -> float | None:
        """Seconds until a job of `cost` could start, `0.0` now, `None` if unknown."""
        present = At.of(stamp(now))
        start = settle(self, cost, present)  # only asks, so it needs no copy
        return None if start is None else seconds(start.stamp - present.stamp)

    def quota_snapshot(self, now: float) -> QuotaSnapshot | None:
        """The stored allowance, or `None` without a quota."""
        return None if self._quota is None else self._quota.snapshot(now)

    def reading(self, now: float) -> ThroughputReading:
        """The values for a controller snapshot."""
        return ThroughputReading(
            limit=self.limit,
            limit_in_force=self.limit_in_force(now),
            effective_limit=self.effective_limit,
            per=self.per,
            strategy=self.strategy,
            available_credits=self.available_credits(now),
            next_eligible_in=self.next_eligible_in(now),
            quota=self.quota_snapshot(now),
        )

    def adjust_quota(self, delta: int, *, now: float) -> int:
        """Change the quota balance and return it. `ValueError` without a quota."""
        if self._quota is None:
            raise ValueError("adjust_quota needs a controller built with quota=")
        self._changed()
        return self._quota.adjust(delta, now=now)

    def update(
        self,
        now: float,
        *,
        limit: int | None = None,
        per: float | timedelta | None = None,
        strategy: Strategy | None = None,
        largest_queued_cost: int,
    ) -> None:
        """Change the pace. Everything is validated before anything changes.

        A fixed window changes at its next boundary; the others change at once
        and keep what was already spent. No change creates credit. Pass the
        largest queued cost so that a change cannot strand a queued job.
        """
        self._changed()
        if limit is None and per is None and strategy is None:
            return
        new_limit = self.limit if limit is None else require_int(limit, "limit", minimum=1)
        new_per = self.per if per is None else duration_seconds(per, "per")
        new_strategy = self._strategy if strategy is None else _require_strategy(strategy)
        if largest_queued_cost > _pace_ceiling(new_strategy, new_limit):
            raise ValueError(
                f"a queued job of cost {largest_queued_cost} could never start after this update"
            )
        same_type = type(new_strategy) is type(self._strategy)
        initial = new_strategy.initial_tokens if isinstance(new_strategy, TokenBucket) else None
        if same_type and initial is not None and initial != self._initial_tokens:
            raise ValueError(
                f"initial_tokens={initial} cannot apply to a bucket that is already running"
            )
        pace = self._pace
        if not same_type:
            self._pace = self._replacement(now, new_strategy, new_limit, new_per)
            self._initial_tokens = initial
        elif isinstance(pace, TokenBucketGate) and isinstance(new_strategy, TokenBucket):
            pace.update(now, limit=new_limit, per=new_per, capacity=new_strategy.capacity)
        else:
            pace.update(now, limit=new_limit, per=new_per)
        self._strategy = new_strategy
        if self._effective is not None:
            self._effective = min(self._effective, new_limit)
            self._pace.set_allowance(now, self._effective)
        if self._pacing is not None:
            self._pacing.retune(self.effective_limit, new_per)

    def _replacement(self, now: float, strategy: Strategy, limit: int, per: float) -> _Pace:
        """A new strategy that starts no more than the old one could right now.

        It also owes what the old window still counts, and a fixed window that
        ended less than the new `per` ago: the new strategy counts per period,
        not from the old boundaries.
        """
        old = self._pace
        ended = (
            old.ended(reached(now), period_ns(per, "per"))
            if isinstance(old, FixedWindowGate)
            else []
        )
        past = sum(cost for _, cost in ended)
        held = 0 if isinstance(old, TokenBucketGate) else old.held(now)
        allowance = limit if self._effective is None else min(self._effective, limit)
        available = max(0, self.available_credits(now) - past)
        # A bucket logs no starts: what it spent is what it lacks of the limit. Against
        # a lowered allowance that would be forgotten, and issued again on a restore.
        due = limit if isinstance(old, TokenBucketGate) else allowance
        owed = max(held + past, due - available)
        pace = _pace(strategy, limit, per, now)
        # Only an effective limit is pinned: without one, the pace must follow later updates.
        if self._effective is not None:
            pace.set_allowance(now, allowance)
        if isinstance(pace, TokenBucketGate):
            pace.charge(now, max(0, pace.available(now) - max(0, allowance - owed)))
        elif isinstance(pace, FixedWindowGate):
            if owed:
                pace.spend(owed, At.of(stamp(now)))
        else:
            for end, cost in ended:
                pace.charge_at(end, cost)
            pace.charge(now, owed - past)
        return pace


def build_gate(
    limit: int,
    per: float | timedelta,
    *,
    strategy: Strategy,
    now: float,
    minimum_start_spacing: float | timedelta | None = None,
    smooth: bool = False,
    quota: Quota | None = None,
) -> ThroughputGate:
    """Validate a throughput configuration and build its gate.

    `now` is the controller's activation time: fixed windows, quota boundaries
    and a bucket's refill count from it.
    """
    require_int(limit, "limit", minimum=1)
    period = duration_seconds(per, "per")
    checked = _require_strategy(strategy)
    spacing = optional_seconds(minimum_start_spacing, "minimum_start_spacing")
    smooth = _require_flag(smooth, "smooth")
    pacing = None
    if smooth or spacing is not None:
        pacing = PacingGate(spacing=spacing, smooth=(limit, period) if smooth else None)
    return ThroughputGate(
        strategy=checked,
        pace=_pace(checked, limit, period, now),
        pacing=pacing,
        quota=None if quota is None else QuotaGate(require_quota(quota), now=now),
    )
