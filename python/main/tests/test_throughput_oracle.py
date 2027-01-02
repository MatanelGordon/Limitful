"""Every limit together under random use, judged by a model in exact rationals.

The model replays what happened as if the cancelled commits never had, so it is
the most a correct gate may allow. A gate may be stricter, never looser.
Times are eighths of a second, exact in floating point.
"""

import itertools
import math
import random
from dataclasses import dataclass, field
from fractions import Fraction
from typing import Any

import pytest
from _throughput_helpers import Job

from limitful import (
    FixedWindow,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
)
from limitful._options import Quota, Strategy
from limitful._throughput import ThroughputGate, build_gate

SPACING = Fraction(1, 4)
SLACK = Fraction(2, 10**9)
PERIODS = [0.5, 1.0, 2.0]


@dataclass(eq=False)
class Start:
    at: Fraction
    cost: int
    window: Fraction  # fixed: the start of its window
    expires: Fraction  # sliding: when it leaves the log
    gap: Fraction  # pacing: the least wait before the next start
    cancelled: bool = False


@dataclass
class Model:
    kind: str
    limit: int
    per: Fraction
    capacity: int
    quota: Quota | None
    spacing: Fraction
    smooth: bool
    effective: int | None = None
    anchor: Fraction = Fraction(0)
    in_force: tuple[int, Fraction] = (0, Fraction(1))  # fixed: limit and period running
    staged: tuple[Fraction, int, Fraction] | None = None
    events: list[tuple[str, Fraction, Any]] = field(default_factory=list[tuple[str, Fraction, Any]])
    starts: list[Start] = field(default_factory=list[Start])

    def allowance(self, limit: int) -> int:
        return limit if self.effective is None else min(self.effective, limit)

    def window(self, now: Fraction) -> tuple[Fraction, Fraction, int]:
        """The fixed window holding `now`: its start, end and limit."""
        if self.staged is not None and now >= self.staged[0]:
            self.anchor, self.in_force = self.staged[0], (self.staged[1], self.staged[2])
            self.staged = None
        limit, per = self.in_force
        start = self.anchor + (now - self.anchor) // per * per
        return start, start + per, limit

    def used(self, now: Fraction) -> int:
        live = [s for s in self.starts if not s.cancelled]
        if self.kind == "fixed":
            opened = self.window(now)[0]
            return sum(s.cost for s in live if s.window == opened)
        return sum(s.cost for s in live if s.expires > now)

    def replay(self, now: Fraction) -> list[tuple[str, Fraction, Any]]:
        """Everything after the first configuration, then the present."""
        return [*self.events[1:], ("now", now, None)]

    def tokens(self, now: Fraction) -> Fraction:
        """The bucket replayed without the cancelled starts."""
        config: tuple[int, Fraction, int] = self.events[0][2]
        rate, per, capacity = config
        level, at = Fraction(capacity), Fraction(0)
        for kind, when, data in self.replay(now):
            if kind == "spend" and data.cancelled:
                continue
            level, at = min(Fraction(capacity), level + (when - at) * rate / per), when
            if kind == "spend":
                level -= data.cost
            elif kind == "pace":
                rate, per, capacity = data
                level = min(level, Fraction(capacity))
        return level

    def balance(self, now: Fraction) -> int:
        """The quota replayed without the cancelled starts."""
        quota = self.quota
        assert quota is not None
        balance = quota.credits if isinstance(quota, ResetQuota) else quota.initial_credits
        index = 0
        for kind, when, data in self.replay(now):
            if kind == "pace" or (kind == "spend" and data.cancelled):
                continue
            if not isinstance(quota, ManualQuota):
                reached = when // Fraction(quota.every)  # type: ignore[arg-type]  # a float here
                if reached > index:
                    filled = balance + (reached - index) * quota.credits
                    balance = (
                        quota.credits
                        if isinstance(quota, ResetQuota)
                        else min(quota.capacity, filled)
                    )
                    index = reached
            if kind == "spend":
                balance -= data.cost
            elif kind == "adjust":
                balance = max(0, min(quota.capacity, balance + data))
        return balance

    def pace_event(self, now: Fraction) -> None:
        self.events.append(("pace", now, (self.allowance(self.limit), self.per, self.capacity)))

    def check_grant(self, now: Fraction, cost: int, context: object) -> None:
        """Whether a start of `cost` at `now` is allowed by every limit."""
        live = [s for s in self.starts if not s.cancelled]
        if live:
            assert now - live[-1].at >= live[-1].gap - SLACK, context
        if self.kind == "bucket":
            assert cost <= self.tokens(now), context
        else:
            limit = self.window(now)[2] if self.kind == "fixed" else self.limit
            used = self.used(now)
            assert cost <= limit, context
            assert used == 0 or used + cost <= self.allowance(limit), (context, used)
        if self.quota is not None:
            assert cost <= self.balance(now), context

    def record(self, now: Fraction, cost: int) -> Start:
        gap = self.spacing
        if self.smooth:
            gap = max(gap, cost * self.per / self.allowance(self.limit))
        window = self.window(now)[0] if self.kind == "fixed" else Fraction(0)
        started = Start(now, cost, window, now + self.per, gap)
        self.starts.append(started)
        self.events.append(("spend", now, started))
        return started

    def update(self, now: Fraction, limit: int, per: Fraction, capacity: int) -> None:
        if self.effective is not None:
            self.effective = min(self.effective, limit)
        self.limit, self.per, self.capacity = limit, per, capacity
        if self.kind == "fixed":
            end = self.window(now)[1]
            self.staged = (end, limit, per)
        for started in self.starts:
            if started.expires > now:
                started.expires = max(started.expires, started.at + per)
        self.pace_event(now)


def scenario(seed: int) -> tuple[random.Random, ThroughputGate, Model]:
    rng = random.Random(seed)
    kind = ("fixed", "sliding", "bucket")[seed % 3]
    limit, per = rng.randint(2, 8), rng.choice(PERIODS)
    capacity = rng.randint(2, 10) if kind == "bucket" else limit
    strategies: dict[str, Strategy] = {
        "fixed": FixedWindow(),
        "sliding": SlidingWindow(),
        "bucket": TokenBucket(capacity=capacity),
    }
    strategy = strategies[kind]
    quota = rng.choice(
        [
            None,
            ManualQuota(capacity=20, initial_credits=12),
            RefillQuota(capacity=12, initial_credits=5, credits=3, every=0.75),
            ResetQuota(capacity=12, credits=9, every=1.5),
        ]
    )
    spacing = rng.choice([None, 0.25])
    smooth = rng.random() < 0.5
    gate = build_gate(
        limit,
        per,
        strategy=strategy,
        now=0.0,
        quota=quota,
        smooth=smooth,
        minimum_start_spacing=spacing,
    )
    model = Model(
        kind,
        limit,
        Fraction(per),
        capacity,
        quota,
        SPACING if spacing else Fraction(0),
        smooth,
        in_force=(limit, Fraction(per)),
    )
    model.pace_event(Fraction(0))
    return rng, gate, model


@pytest.mark.parametrize("seed", range(240))
def test_no_combination_of_limits_over_admits(seed: int) -> None:
    rng, gate, model = scenario(seed)
    now = 0.0
    held: list[tuple[Job, Start]] = []
    for step in range(250):
        now += rng.choice([0.0, 0.0, 0.0, 0.125, 0.25, 0.5, 0.875, 2.0])
        at = Fraction(now)
        context = (seed, step, now)
        roll = rng.random()
        if roll < 0.55:
            job = Job(rng.randint(1, 5))
            if gate.refusal(job.cost) is None:
                blocked = gate.check(job, now)
                if blocked is None:
                    model.check_grant(at, job.cost, context)
                    gate.commit(job, now)
                    held.append((job, model.record(at, job.cost)))
                else:
                    assert blocked.until is None or blocked.until > now, context
        elif roll < 0.80 and held:
            # The newest is the one whose refund is hardest to get right.
            index = len(held) - 1 if rng.random() < 0.6 else rng.randrange(len(held))
            job, started = held.pop(index)
            if rng.random() < 0.7:
                gate.cancel(job)
                started.cancelled = True
            else:
                gate.release(job)
        elif roll < 0.86:
            effective = rng.randint(1, gate.limit)
            gate.set_effective_limit(now, effective)
            model.effective = effective
            model.pace_event(at)
        elif roll < 0.92:
            limit, per = rng.randint(2, 8), rng.choice(PERIODS)
            capacity = rng.randint(5, 10) if model.kind == "bucket" else limit
            new = TokenBucket(capacity=capacity) if model.kind == "bucket" else None
            gate.update(now, limit=limit, per=per, strategy=new, largest_queued_cost=0)
            model.update(at, limit, Fraction(per), capacity)
        elif model.quota is not None:
            delta = rng.randint(-6, 8)
            model.events.append(("adjust", at, delta))
            gate.adjust_quota(delta, now=now)
        if model.quota is not None:
            snapshot = gate.quota_snapshot(now)
            assert snapshot is not None and snapshot.balance <= model.balance(at), context
        if model.kind == "bucket":
            assert gate.available_credits(now) <= max(0, math.floor(model.tokens(at))), context


@pytest.mark.parametrize("seed", range(150))
def test_the_estimate_is_never_later_than_the_start_it_predicts(seed: int) -> None:
    """D-115: a later estimate would reject a job that can start in time."""
    rng, gate, _ = scenario(seed)
    now = 0.0
    for _ in range(rng.randint(0, 30)):
        now += rng.choice([0.0, 0.125, 0.5, 1.0])
        job = Job(rng.randint(1, 4))
        if gate.refusal(job.cost) is None and gate.check(job, now) is None:
            gate.commit(job, now)
    ceiling = min(gate.max_cost, 4)
    queue = [
        Job(
            rng.randint(1, ceiling),
            start_by=now + rng.choice([0.25, 1.0, 4.0]) if rng.random() < 0.3 else None,
        )
        for _ in range(rng.randint(0, 8))
    ]
    mine = Job(rng.randint(1, ceiling))
    estimate = gate.earliest_start(mine, queue, now)

    # Serve the queue as the dispatcher would: strictly head first, waking when told.
    waiting = [*queue, mine]
    actual: float | None = None
    for _ in itertools.count():
        head = waiting[0]
        if head.start_by is not None and now >= head.start_by:
            waiting.pop(0)
            continue
        blocked = gate.check(head, now)
        if blocked is None:
            gate.commit(waiting.pop(0), now)
            if head is mine:
                actual = now
                break
            continue
        times = [t for t in (blocked.until, head.start_by) if t is not None]
        if not times:
            break
        now = min(times)

    if estimate is not None and actual is not None:
        assert estimate <= actual + 2e-9, (seed, estimate, actual, queue)
