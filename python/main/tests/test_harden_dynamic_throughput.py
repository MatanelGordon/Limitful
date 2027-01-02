"""Random traffic over throughput keys that are evicted and created again.

The oracle is written from the documented limits and shares no code with the library:
- inside one incarnation of a group, a start must be one the limits allow, and a queued
  head that the limits allow must not be left waiting while the ceiling has room;
- across incarnations, the merged starts of a key must look as if the group had never
  been dropped (sliding window, token bucket, spacing and smooth gap);
- a group with work is never evicted, and a newcomer is refused only when none could be.

`LIMITFUL_HARDEN_SEEDS=<count>` widens the sweep; a failure names its seed and step.
"""

import asyncio
import os
import random
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    DynamicGroupController,
    FixedWindow,
    GroupCapacityReached,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    InvalidJobOptionsError,
    JobFinished,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
)
from limitful.testing import ManualClock, settle

SEEDS = int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "0")) or 60
EPS = 1e-6


@dataclass(frozen=True)
class Policy:
    kind: str  # "fixed", "sliding" or "bucket"
    limit: int
    per: int
    capacity: int  # of the bucket; the limit for a window
    initial: int
    spacing: float
    smooth: bool
    quota: str  # "", "refill" or "reset"
    quota_capacity: int
    quota_initial: int
    quota_credits: int
    quota_every: int
    queue_wait: int | None
    execution: int | None

    @property
    def max_cost(self) -> int:
        cost = self.capacity
        if self.quota == "refill":
            cost = min(cost, self.quota_capacity)
        if self.quota == "reset":
            cost = min(cost, self.quota_credits)
        return cost

    @property
    def recovery(self) -> float:
        """The table of the docs page: the longest of what the limits take to recover."""
        pace = self.capacity * self.per / self.limit if self.kind == "bucket" else float(self.per)
        stored = 0
        if self.quota == "refill":
            stored = -(-self.quota_capacity // self.quota_credits) * self.quota_every
        if self.quota == "reset":
            stored = self.quota_every
        return max(pace, self.spacing, float(stored))

    @property
    def starts_full(self) -> bool:
        if self.kind == "bucket" and self.initial < self.capacity:
            return False
        return not (self.quota == "refill" and self.quota_initial < self.quota_capacity)


def policy_of(seed: int, key: str) -> Policy:
    rng = random.Random(f"{seed}:{key}")
    kind = rng.choice(["fixed", "sliding", "bucket"])
    limit = rng.randint(1, 4)
    per = rng.randint(2, 8)
    capacity = rng.randint(1, 5) if kind == "bucket" else limit
    initial = rng.randint(0, capacity) if kind == "bucket" and rng.random() < 0.3 else capacity
    quota = rng.choice(["", "", "", "refill", "reset"])
    quota_capacity = rng.randint(1, 5)
    return Policy(
        kind=kind,
        limit=limit,
        per=per,
        capacity=capacity,
        initial=initial,
        spacing=rng.choice([0.0, 0.0, 1.0, float(per), per * 2.0]),
        smooth=rng.random() < 0.25,
        quota=quota,
        quota_capacity=quota_capacity,
        quota_initial=(rng.randint(0, quota_capacity) if rng.random() < 0.3 else quota_capacity),
        quota_credits=rng.randint(1, quota_capacity),
        quota_every=rng.randint(3, 15),
        queue_wait=rng.choice([None, None, None, 9]),
        execution=rng.choice([None, None, None, 4]),
    )


def config_of(p: Policy) -> GroupConfig:
    strategy: Any = FixedWindow()
    if p.kind == "sliding":
        strategy = SlidingWindow()
    elif p.kind == "bucket":
        initial = None if p.initial == p.capacity else p.initial
        strategy = TokenBucket(capacity=p.capacity, initial_tokens=initial)
    quota: Any = None
    if p.quota == "refill":
        quota = RefillQuota(
            capacity=p.quota_capacity,
            initial_credits=p.quota_initial,
            credits=p.quota_credits,
            every=p.quota_every,
        )
    elif p.quota == "reset":
        quota = ResetQuota(capacity=p.quota_capacity, credits=p.quota_credits, every=p.quota_every)
    return GroupConfig.throughput(
        p.limit,
        p.per,
        strategy=strategy,
        max_queued=4,
        minimum_start_spacing=p.spacing or None,
        smooth=p.smooth,
        quota=quota,
        queue_wait_timeout=p.queue_wait,
        execution_timeout=p.execution,
    )


def gap_after(p: Policy, cost: int) -> float:
    return max(p.spacing, cost * p.per / p.limit if p.smooth else 0.0)


class Incarnation:
    """The limits of one live group, from the documented rules alone."""

    def __init__(self, p: Policy, born: float) -> None:
        self.p = p
        self.born = born
        self.starts: list[tuple[float, int]] = []
        self.tokens = float(p.initial)
        self.refilled_at = born
        self.balance = p.quota_initial if p.quota == "refill" else p.quota_credits
        self.boundaries = 0

    def _tokens(self, now: float) -> float:
        rate = self.p.limit / self.p.per
        return min(float(self.p.capacity), self.tokens + (now - self.refilled_at) * rate)

    def _balance(self, now: float) -> tuple[int, int]:
        p = self.p
        passed = int((now + EPS / 2 - self.born) // p.quota_every)
        if passed <= self.boundaries:
            return self.balance, self.boundaries
        if p.quota == "reset":
            return p.quota_credits, passed
        gained = (passed - self.boundaries) * p.quota_credits
        return min(p.quota_capacity, self.balance + gained), passed

    def refusal(self, now: float, cost: int) -> str | None:
        """Which limit forbids a start of `cost` at `now`, if any."""
        p = self.p
        if self.starts:
            at, last = self.starts[-1]
            if now - at < gap_after(p, last):
                return f"gap since {at}"
        if p.kind == "fixed":
            window = int((now - self.born) // p.per)
            # A start noted a rounding error before a boundary belongs to the window after it.
            used = sum(
                c for t, c in self.starts if int((t + EPS / 2 - self.born) // p.per) == window
            )
            if used + cost > p.limit:
                return f"fixed window {window} holds {used}"
        elif p.kind == "sliding":
            used = sum(c for t, c in self.starts if t > now - p.per)
            if used + cost > p.limit:
                return f"sliding window holds {used}"
        elif self._tokens(now) < cost - 1e-9:
            return f"bucket holds {self._tokens(now)}"
        if p.quota and self._balance(now)[0] < cost:
            return f"quota holds {self._balance(now)[0]}"
        return None

    def spend(self, now: float, cost: int) -> None:
        if self.p.kind == "bucket":
            self.tokens = self._tokens(now) - cost
            self.refilled_at = now
        if self.p.quota:
            balance, self.boundaries = self._balance(now)
            self.balance = balance - cost
        self.starts.append((now, cost))


def merged_violation(p: Policy, starts: list[tuple[float, int]]) -> str | None:
    """What a group that was never dropped would also have forbidden."""
    tokens, at = float(p.initial), 0.0
    for index, (now, cost) in enumerate(starts):
        if index:
            before, last = starts[index - 1]
            if now - before < gap_after(p, last) - EPS:
                return f"gap between {before} and {now}"
        if p.kind == "sliding":
            used = sum(c for t, c in starts[: index + 1] if t > now - p.per + EPS)
            if used > p.limit:
                return f"{used} credits in the window ending at {now}"
        if p.kind == "bucket":
            if index:
                tokens = min(float(p.capacity), tokens + (now - at) * p.limit / p.per)
            at = now
            tokens -= cost
            # The first bucket may have earned credit before its first start.
            if index == 0:
                tokens = float(p.capacity - cost)
            if tokens < -EPS:
                return f"bucket overdrawn to {tokens} at {now}"
    return None


@dataclass
class Job:
    key: str
    cost: int
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    call: "asyncio.Task[object] | None" = None
    queued: bool = False
    started: bool = False
    ended: bool = False


class World:
    def __init__(self, seed: int) -> None:
        self.seed = seed
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.max_groups = rng.randint(1, 4)
        self.ttl = rng.randint(1, 6)
        self.ceiling = rng.choice([None, None, 1, 2, 3])
        self.keys = [f"k{i}" for i in range(self.max_groups + rng.randint(1, 2))]
        self.policies = {key: policy_of(seed, key) for key in self.keys}
        self.jobs: dict[str, Job] = {}
        self.live: dict[str, Incarnation] = {}
        self.history: dict[str, list[tuple[float, int]]] = {key: [] for key in self.keys}
        self.last_use: dict[str, float] = {}
        self.running: Counter[str] = Counter()
        self.problems: list[str] = []
        self.released = False
        self.counts: Counter[str] = Counter()
        self.controller = DynamicGroupController(
            configure_group=lambda key: config_of(self.policies[key]),
            idle_time_to_live=self.ttl,
            max_active_groups=self.max_groups,
            global_concurrency=self.ceiling,
            clock=self.clock,
        )
        self.controller.subscribe(self.on_event)

    # -- what the library announces ------------------------------------------

    def _busy(self, key: str) -> bool:
        return bool(self.running[key]) or any(
            job.key == key and not job.ended and (job.queued or job.started)
            for job in self.jobs.values()
        )

    def _keep(self, key: str) -> float:
        p = self.policies[key]
        incarnation = self.live[key]
        longest = max(float(self.ttl), p.recovery)
        if not incarnation.starts and p.starts_full:
            return float(self.ttl)
        return longest

    def on_event(self, event: LimitfulEvent) -> None:
        now = self.clock.now()
        if isinstance(event, GroupCreated):
            self.counts["created"] += 1
            if event.group in self.live:
                self.problems.append(f"{event.group} created twice")
            self.live[event.group] = Incarnation(self.policies[event.group], now)
            self.last_use[event.group] = now
            if len(self.live) > self.max_groups:
                self.problems.append(f"{len(self.live)} live groups, limit {self.max_groups}")
        elif isinstance(event, GroupEvicted):
            self.counts["evicted"] += 1
            key = event.group
            if self._busy(key):
                self.problems.append(f"{key} evicted with work at {now}")
            idle = now - self.last_use[key]
            if idle < self._keep(key) - EPS:
                self.problems.append(f"{key} evicted after {idle}s, kept {self._keep(key)}")
            del self.live[key]
        elif isinstance(event, GroupCapacityReached):
            self.counts["refused-capacity"] += 1
            if len(self.live) < self.max_groups:
                self.problems.append("refused below the key limit")
            for key in self.live:
                if not self._busy(key) and now - self.last_use[key] > self._keep(key) + EPS:
                    self.problems.append(
                        f"refused although {key} was idle {now - self.last_use[key]}s"
                    )
        elif isinstance(event, JobQueued):
            self.jobs[event.job_id].queued = True
        elif isinstance(event, JobStarted):
            self._started(event.job_id, now)
        elif isinstance(event, (JobFinished, JobRejected)):
            job = self.jobs.get(event.job_id)
            if job is None:
                return
            if job.ended:
                self.problems.append(f"{event.job_id} ended twice")
            job.ended = True
            self.last_use[job.key] = now

    def _started(self, job_id: str, now: float) -> None:
        job = self.jobs[job_id]
        if job.ended or job.started:
            self.problems.append(f"{job_id} started after it ended or twice")
        job.started = True
        self.counts["started"] += 1
        incarnation = self.live.get(job.key)
        if incarnation is None:
            self.problems.append(f"{job_id} started without a live group")
            return
        refusal = incarnation.refusal(now + EPS, job.cost)
        if refusal is not None:
            self.problems.append(
                f"{job_id} of {job.key} cost {job.cost} started at {now} past the limit: "
                f"{refusal}; {incarnation.p}; born {incarnation.born}"
            )
        incarnation.spend(now, job.cost)
        self.history[job.key].append((now, job.cost))
        if self.ceiling is not None and self.running.total() >= self.ceiling:
            self.problems.append("ceiling passed")

    # -- operations -----------------------------------------------------------

    async def _work(self, job: Job) -> None:
        self.running[job.key] += 1
        try:
            await job.gate.wait()
        finally:
            self.running[job.key] -= 1

    async def _call(self, job_id: str, job: Job, slot: bool, options: dict[str, Any]) -> object:
        try:
            if slot:
                async with self.controller.slot(group=job.key, id=job_id, **options):
                    await self._work(job)
                return None
            await self.controller.run(self._work, job, group=job.key, id=job_id, **options)
        except InvalidJobOptionsError:
            if job.cost <= self.policies[job.key].max_cost:
                self.problems.append(f"cost {job.cost} refused: {self.policies[job.key]}")
            self.last_use[job.key] = self.clock.now()  # a refused use restarts the idle time
        except Exception as error:  # every outcome is checked through the events
            return error
        return None

    def submit(self, number: int) -> None:
        rng = self.rng
        key = rng.choice(self.keys)
        p = self.policies[key]
        cost = rng.randint(1, p.max_cost)
        if rng.random() < 0.05:
            cost = p.max_cost + 1
        job_id = f"j{number}"
        job = self.jobs[job_id] = Job(key, cost)
        if self.released or rng.random() < 0.5:
            job.gate.set()
        options: dict[str, Any] = {"cost": cost}
        if rng.random() < 0.1:
            options["deadline"] = rng.choice([0, 3, 12])
        job.call = asyncio.create_task(self._call(job_id, job, rng.random() < 0.2, options))

    async def step(self, number: int) -> None:
        rng = self.rng
        roll = rng.random()
        pending = [j for j in self.jobs.values() if j.call is not None and not j.call.done()]
        if roll < 0.5:
            self.submit(number)
        elif roll < 0.6 and pending:
            rng.choice(pending).gate.set()
        elif roll < 0.67 and pending:
            chosen = rng.choice(pending)
            assert chosen.call is not None
            chosen.call.cancel()
        else:
            await self.clock.advance(rng.choice([0.5, 1, 1, 2, 3, 5, 8, 13, 21, 40]))

    def _check_asking(self, now: float, room: bool) -> None:
        """`can_start_now` of a live group says what its limits say."""
        key = self.rng.choice(self.keys)
        cost = self.rng.randint(1, self.policies[key].max_cost)
        answer = self.controller.can_start_now(key, cost=cost)
        incarnation = self.live.get(key)
        waiting = any(
            job.key == key and job.queued and not job.started and not job.ended
            for job in self.jobs.values()
        )
        if incarnation is None:
            return  # a group that does not exist is never configured by a question
        if answer and (waiting or not room or incarnation.refusal(now + EPS, cost) is not None):
            self.problems.append(f"can_start_now({key}, cost={cost}) is True at {now}")
        if not answer and not waiting and room and incarnation.refusal(now - EPS, cost) is None:
            self.problems.append(f"can_start_now({key}, cost={cost}) is False at {now}")

    def check(self) -> None:
        """With the loop idle: nobody queued could start now."""
        room = self.ceiling is None or self.running.total() < self.ceiling
        now = self.clock.now()
        self._check_asking(now, room)
        if room:
            for key, incarnation in self.live.items():
                head = next(
                    (
                        (name, job)
                        for name, job in self.jobs.items()
                        if job.key == key and job.queued and not job.started and not job.ended
                    ),
                    None,
                )
                if head is None:
                    continue
                if incarnation.refusal(now - EPS, head[1].cost) is None:
                    self.problems.append(
                        f"{head[0]} of {key} (cost {head[1].cost}) waits at {now} although "
                        f"its limits allow it: {incarnation.p}; born {incarnation.born}; "
                        f"starts {incarnation.starts}"
                    )
        assert self.problems == [], self.problems[:3]

    async def finish(self) -> None:
        self.released = True
        for job in self.jobs.values():
            job.gate.set()
        closer = asyncio.create_task(self.controller.aclose())
        await settle()
        for _ in range(400):
            if closer.done():
                break
            await self.clock.advance(50)
        assert closer.done(), f"close hangs: {self.clock.pending_timers} timers pending"
        await closer
        await settle()
        calls = [job.call for job in self.jobs.values() if job.call is not None]
        assert all(call.done() for call in calls), "a caller never got an answer"
        assert self.clock.pending_timers == 0
        assert self.running.total() == 0
        snapshot = self.controller.snapshot()
        assert snapshot.active_groups == 0
        totals = snapshot.totals
        assert totals.accepted == (
            totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
        ), totals
        for key, starts in self.history.items():
            violation = merged_violation(self.policies[key], starts)
            assert violation is None, f"{key}: {violation}; {self.policies[key]}; {starts}"
        assert self.problems == [], self.problems[:3]


async def run_world(seed: int, steps: int = 90) -> Counter[str]:
    world = World(seed)
    step = -1
    try:
        for step in range(steps):  # noqa: B007  # the failure message names it
            await world.step(step)
            await settle()
            world.check()
        await world.finish()
    except AssertionError as error:
        raise AssertionError(f"seed {seed}, step {step}: {error}") from error
    finally:
        for job in world.jobs.values():
            job.gate.set()
    return world.counts


@pytest.mark.parametrize("batch", range(6))
async def test_limits_hold_across_eviction_and_re_creation(batch: int) -> None:
    total: Counter[str] = Counter()
    for seed in range(batch * SEEDS // 6, (batch + 1) * SEEDS // 6):
        total += await run_world(seed)
    # The histories must actually reach what they are here to check.
    assert total["evicted"] and total["started"]
