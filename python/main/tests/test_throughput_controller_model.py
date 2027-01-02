"""Randomized runs of the real controller against the definitions of its limits."""

import asyncio
import random
from dataclasses import dataclass
from fractions import Fraction
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _throughput_controller_helpers import assert_nothing_left
from _throughput_controller_model import Model, Quota, Start, Strategy, balance_at

from limitful import (
    ControllerClosedError,
    CreditsSpent,
    FixedWindow,
    JobCancelledError,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    TokenBucket,
    UnboundedWait,
)
from limitful.testing import EventRecorder, ManualClock, settle

# Events fall on eighths of a second plus a prime fraction, so that a cancellation or
# an expiry never ties with a start, whose time the rules put on other fractions.
EIGHTH = Fraction(1, 8)
CANCEL_AT, ADJUST_AT, UPDATE_AT = Fraction(1, 776), Fraction(2, 776), Fraction(3, 776)
EXPIRY_OFFSET = Fraction(5, 776)  # never ties with a cancellation
STRATEGIES = ("fixed", "sliding", "bucket")
TOLERANCE = 1e-7


def _strategy(kind: str, rng: random.Random, limit: int) -> Strategy:
    if kind == "fixed":
        return FixedWindow()
    if kind == "sliding":
        return SlidingWindow()
    capacity = rng.randint(3, max(3, limit + 3))
    initial = rng.choice([None, rng.randint(0, capacity)])
    return TokenBucket(capacity=capacity, initial_tokens=initial)


def _quota(rng: random.Random) -> Quota | None:
    mode = rng.choice(["none", "none", "manual", "refill", "reset"])
    capacity = rng.randint(3, 9)
    every = float(rng.randint(1, 20) * EIGHTH)
    if mode == "manual":
        return ManualQuota(capacity=capacity, initial_credits=rng.randint(0, capacity))
    if mode == "refill":
        return RefillQuota(
            capacity=capacity,
            initial_credits=rng.randint(0, capacity),
            credits=rng.randint(1, 4),
            every=every,
        )
    if mode == "reset":
        return ResetQuota(capacity=capacity, credits=rng.randint(3, capacity), every=every)
    return None


@dataclass
class _Job:
    name: str
    arrives: Fraction
    cost: int
    cancel_at: Fraction | None
    runs_for: int  # how many later events pass before it ends


def _jobs(rng: random.Random, count: int) -> list[_Job]:
    jobs: list[_Job] = []
    now = Fraction(0)
    for n in range(count):
        now += rng.choice([0, 0, 1, 2, 5, 13]) * EIGHTH
        cancel = None
        if rng.random() < 0.25:
            cancel = now + rng.randint(0, 24) * EIGHTH + CANCEL_AT
        jobs.append(_Job(str(n), now, rng.choice([1, 1, 1, 2, 3]), cancel, rng.randint(0, 6)))
    return jobs


def _predict(
    model: Model, jobs: list[_Job], queue_wait: Fraction | None
) -> dict[str, tuple[str, Fraction | None]]:
    """What the definitions say happens to each job of a FIFO queue."""
    starts: list[Start] = []
    fate: dict[str, tuple[str, Fraction | None]] = {}
    head_free: Fraction | None = Fraction(0)  # None: someone ahead never leaves
    for job in jobs:
        expires = None if queue_wait is None else job.arrives + queue_wait
        ends = [(at, how) for at, how in ((job.cancel_at, "cancelled"), (expires, "expired")) if at]
        leaves = min(ends, default=None)
        due = None
        if head_free is not None:
            due = model.earliest(max(job.arrives, head_free), job.cost, starts)
        # A wait that runs out at the very instant of the start wins over the start.
        gone_first = leaves is not None and (
            due is None or leaves[0] < due or (leaves == (due, "expired"))
        )
        if leaves is not None and gone_first:
            fate[job.name] = (leaves[1], None)
            if head_free is not None:
                head_free = max(head_free, leaves[0])
        elif due is None:
            fate[job.name] = ("stuck", None)
            head_free = None
        else:
            starts.append((due, job.cost))
            fate[job.name] = ("started", due)
            head_free = due
    return fate


class _Driver:
    """Runs the events of a scenario against a controller, in time order."""

    def __init__(self, controller: ThroughputController, clock: ManualClock) -> None:
        self.controller = controller
        self.clock = clock
        self.tasks: dict[str, asyncio.Task[str]] = {}
        self.started: dict[str, float] = {}
        self.holding: dict[str, asyncio.Event] = {}
        self._ends: list[tuple[int, str]] = []

    async def job(self, name: str) -> str:
        self.started[name] = self.clock.now()
        await self.holding[name].wait()
        return name

    async def to(self, at: Fraction) -> None:
        await self.clock.advance(max(0.0, float(at) - self.clock.now()))

    def submit(self, job: _Job, **options: Any) -> None:
        self.holding[job.name] = asyncio.Event()
        self.tasks[job.name] = asyncio.create_task(
            self.controller.run(self.job, job.name, cost=job.cost, id=job.name, **options)
        )
        self._ends.append((job.runs_for, job.name))

    async def step(self) -> None:
        """Let the running jobs whose turn has come end."""
        await settle()
        waiting, self._ends = self._ends, []
        for left, name in waiting:
            if name in self.started and left <= 0:
                self.holding[name].set()
            else:
                self._ends.append((left - 1, name))
        await settle()

    def release_all(self) -> None:
        for event in self.holding.values():
            event.set()


def _check_stall_and_timers(controller: ThroughputController, clock: ManualClock) -> None:
    snapshot = controller.snapshot()
    # TC-019: one wake-up, whatever waits; and a queue that time can serve has one.
    assert clock.pending_timers <= 1
    if snapshot.queued and not isinstance(controller.options.quota, ManualQuota):
        assert clock.pending_timers == 1


# TC-001: each strategy. TC-002. TC-003.
# TC-006: one spend per start. TC-014: a cancelled queued job spends nothing.
# TC-015: nor does an expired one. TC-023: jobs stay in flight meanwhile.
@pytest.mark.parametrize("seed", range(60))
@pytest.mark.parametrize("kind", STRATEGIES)
async def test_starts_match_the_definitions(kind: str, seed: int) -> None:
    rng = random.Random(f"{kind}-{seed}")
    limit = rng.randint(3, 7)
    per = rng.randint(2, 16) * EIGHTH
    strategy = _strategy(kind, rng, limit)
    spacing = rng.choice([Fraction(0), Fraction(0), rng.randint(1, 4) * EIGHTH])
    smooth = rng.random() < 0.25
    quota = _quota(rng)
    queue_wait = None
    if rng.random() < 0.4:
        queue_wait = rng.randint(4, 40) * EIGHTH + EXPIRY_OFFSET
    jobs = _jobs(rng, rng.randint(5, 25))
    adjustments: list[tuple[Fraction, int]] = []
    if quota is not None:
        adjustments = sorted(
            (rng.randint(0, 80) * EIGHTH + ADJUST_AT, rng.randint(-4, 8))
            for _ in range(rng.randint(0, 5))
        )
    model = Model(limit, per, strategy, spacing, smooth, quota, adjustments)
    expected = _predict(model, jobs, queue_wait)

    clock = ManualClock()
    controller = ThroughputController(
        limit,
        float(per),
        strategy=strategy,
        minimum_start_spacing=float(spacing) or None,
        smooth=smooth,
        quota=quota,
        queue_wait_timeout=None if queue_wait is None else float(queue_wait),
        clock=clock,
    )
    recorder = EventRecorder()
    controller.subscribe(recorder)
    driver = _Driver(controller, clock)
    events: list[tuple[Fraction, int, str, int]] = []
    for n, job in enumerate(jobs):
        events.append((job.arrives, n, "submit", n))
        if job.cancel_at is not None:
            events.append((job.cancel_at, n, "cancel", n))
    events += [(at, n, "adjust", delta) for n, (at, delta) in enumerate(adjustments)]
    for at, _, what, value in sorted(events, key=lambda event: event[:2]):
        await driver.to(at)
        if what == "submit":
            driver.submit(jobs[value])
        elif what == "cancel":
            driver.tasks[jobs[value].name].cancel()
        else:
            await controller.adjust_quota(value)
        await driver.step()
        _check_stall_and_timers(controller, clock)
    await clock.advance(300)
    driver.release_all()
    await controller.aclose(mode="cancel-pending")
    results = dict(
        zip(
            driver.tasks,
            await asyncio.gather(*driver.tasks.values(), return_exceptions=True),
            strict=True,
        )
    )

    for job in jobs:
        how, due = expected[job.name]
        label = (job.name, how, due, driver.started.get(job.name), results[job.name])
        if how == "started":
            assert due is not None
            assert driver.started.get(job.name) == pytest.approx(float(due), abs=TOLERANCE), label
        else:
            assert job.name not in driver.started, label
            kinds = {
                "cancelled": asyncio.CancelledError,
                "expired": TimedOutError,
                "stuck": JobCancelledError,
            }
            assert isinstance(results[job.name], kinds[how]), label
    spent = sorted((event.job_id, event.cost) for event in recorder.of_type(CreditsSpent))
    assert spent == sorted((job.name, job.cost) for job in jobs if job.name in driver.started)
    assert_nothing_left(controller, clock)


class _Rules:
    """The limits in force while `update` keeps changing them, from their definitions.

    After a change of strategy only later starts are counted, which allows at least
    as much as the controller may; the snapshot check covers what is carried over.
    """

    def __init__(self, limit: int, per: Fraction, strategy: Strategy, quota: Quota | None) -> None:
        self.limit, self.per, self.strategy, self.quota = limit, per, strategy, quota
        self.adjustments: list[tuple[Fraction, int]] = []
        self.starts: list[Start] = []
        self._new_pace(Fraction(0))

    def _new_pace(self, now: Fraction) -> None:
        self.anchor, self.window_per, self.window_limit = now, self.per, self.limit
        self.staged: tuple[Fraction, Fraction, int] | None = None
        self.log: list[tuple[Fraction, Fraction, int]] = []  # start, expiry, cost
        if isinstance(self.strategy, TokenBucket):
            initial = self.strategy.initial_tokens
            capacity = self.strategy.capacity
            self.level = Fraction(capacity if initial is None or now else initial)
        self.refilled_at = now

    def _settle(self, now: Fraction) -> None:
        if self.staged is not None and now >= self.staged[0]:
            self.anchor, self.window_per, self.window_limit = self.staged
            self.staged = None

    def _refill(self, now: Fraction) -> None:
        if isinstance(self.strategy, TokenBucket):
            gained = (now - self.refilled_at) * self.limit / self.per
            self.level = min(Fraction(self.strategy.capacity), self.level + gained)
            self.refilled_at = now

    def update(
        self, now: Fraction, limit: int | None, per: Fraction | None, strategy: Strategy | None
    ) -> None:
        self._refill(now)
        self._settle(now)
        switched = strategy is not None and type(strategy) is not type(self.strategy)
        self.limit = self.limit if limit is None else limit
        self.per = self.per if per is None else per
        self.strategy = self.strategy if strategy is None else strategy
        if switched:
            self._new_pace(now)
        elif isinstance(self.strategy, FixedWindow):
            passed = (now - self.anchor) // self.window_per
            boundary = self.anchor + (passed + 1) * self.window_per
            self.staged = (boundary, self.per, self.limit)
        elif isinstance(self.strategy, SlidingWindow):
            self.log = [
                (at, max(expiry, at + self.per), cost)
                for at, expiry, cost in self.log
                if expiry > now
            ]
        else:
            self.level = min(self.level, Fraction(self.strategy.capacity))

    def start(self, now: Fraction, cost: int, slack: Fraction) -> None:
        """Assert that a start of `cost` at `now` breaks no rule."""
        self._refill(now + slack)
        self._settle(now + slack)
        if isinstance(self.strategy, FixedWindow):
            window = (now + slack - self.anchor) // self.window_per
            used = sum(
                c
                for at, _, c in self.log
                if (at + slack - self.anchor) // self.window_per == window and at >= self.anchor
            )
            assert used + cost <= self.window_limit, ("fixed window", float(now))
        elif isinstance(self.strategy, SlidingWindow):
            used = sum(c for _, expiry, c in self.log if expiry > now + slack)
            assert used + cost <= self.limit, ("sliding window", float(now))
        else:
            self.level -= cost
            assert self.level >= -slack * 100, ("bucket", float(now))
        self.log.append((now, now + self.per, cost))
        self.starts.append((now, cost))
        if self.quota is not None:
            seen = [(at - slack, c) for at, c in self.starts]
            left = balance_at(self.quota, now + slack, seen, self.adjustments)
            assert left >= 0, ("quota", float(now))


def _change(rng: random.Random) -> dict[str, Any]:
    change: dict[str, Any] = {}
    what = rng.choice(["limit", "per", "strategy", "max_queued", "limit+per"])
    if "limit" in what:
        change["limit"] = rng.randint(3, 8)
    if "per" in what:
        change["per"] = float(rng.randint(2, 24) * EIGHTH)
    if what == "strategy":
        change["strategy"] = rng.choice(
            [FixedWindow(), SlidingWindow(), TokenBucket(capacity=rng.randint(3, 8))]
        )
    if what == "max_queued":
        change["max_queued"] = rng.randint(1, 30)
    return change


def _is_new_starting_level(strategy: Strategy) -> bool:
    return isinstance(strategy, TokenBucket) and strategy.initial_tokens is not None


# TC-021: drain honours the pace. TC-022: cancel-pending spends nothing for queued jobs.
# TC-024: nothing is taken after shutdown began.
@pytest.mark.parametrize("seed", range(60))
@pytest.mark.parametrize("kind", STRATEGIES)
async def test_no_update_breaks_the_limit_in_force(kind: str, seed: int) -> None:
    rng = random.Random(f"update-{kind}-{seed}")
    limit = rng.randint(3, 7)
    per = rng.randint(2, 16) * EIGHTH
    strategy = _strategy(kind, rng, limit)
    if _is_new_starting_level(strategy):
        assert isinstance(strategy, TokenBucket)
        strategy = TokenBucket(capacity=strategy.capacity)
    spacing = rng.choice([Fraction(0), Fraction(0), rng.randint(1, 3) * EIGHTH])
    smooth = rng.random() < 0.25
    quota = _quota(rng)
    grace = rng.choice([None, 2.5])
    jobs = _jobs(rng, rng.randint(8, 30))
    horizon = jobs[-1].arrives + 4

    clock = ManualClock()
    controller = ThroughputController(
        limit,
        float(per),
        strategy=strategy,
        minimum_start_spacing=float(spacing) or None,
        smooth=smooth,
        quota=quota,
        overflow=UnboundedWait(),
        graceful_shutdown_period=grace,
        clock=clock,
    )
    rules = _Rules(limit, per, strategy, quota)
    pacing: list[tuple[Fraction, int, Fraction]] = []  # start, cost, seconds per credit
    spent_ids: list[str] = []

    def on_event(event: object) -> None:
        if not isinstance(event, CreditsSpent):
            return
        now = Fraction(event.occurred_at)
        slack = Fraction(1, 10**7)
        if pacing:
            at, cost, each = pacing[-1]
            gap = max(spacing, cost * each if smooth else Fraction(0))
            assert now - at >= gap - slack, ("pacing", float(now))
        rules.start(now, event.cost, slack)
        spent_ids.append(event.job_id)
        pacing.append((now, event.cost, rules.per / rules.limit))

    controller.subscribe(on_event)
    driver = _Driver(controller, clock)
    events: list[tuple[Fraction, int, str, int]] = []
    for n, job in enumerate(jobs):
        events.append((job.arrives, n, "submit", n))
        if job.cancel_at is not None:
            events.append((job.cancel_at, n, "cancel", n))
    for n in range(rng.randint(1, 8)):
        events.append((rng.randint(0, int(horizon * 8)) * EIGHTH + UPDATE_AT, n, "update", n))
    if quota is not None:
        for n in range(rng.randint(0, 5)):
            at = rng.randint(0, int(horizon * 8)) * EIGHTH + ADJUST_AT
            events.append((at, n, "adjust", rng.randint(-4, 8)))
    close_mode = rng.choice([None, None, "drain", "cancel-pending"])
    if close_mode is not None:
        at = rng.randint(0, int(horizon * 8)) * EIGHTH + Fraction(4, 776)
        events.append((at, 0, "close", 0))
    closing: asyncio.Task[None] | None = None
    generation = 0
    cancelled: set[str] = set()
    for at, _, what, value in sorted(events, key=lambda event: event[:2]):
        await driver.to(at)
        now = Fraction(clock.now())
        if what == "submit":
            driver.submit(jobs[value])
        elif what == "cancel":
            name = jobs[value].name
            if name in driver.tasks and not driver.tasks[name].done():
                cancelled.add(name)
                driver.tasks[name].cancel()
        elif what == "adjust":
            if controller.snapshot().state != "closed":
                rules.adjustments.append((now, value))
                await controller.adjust_quota(value)
        elif what == "update":
            change = _change(rng)
            before = controller.snapshot()
            if before.state == "closed":
                continue
            pace = (change.get("limit"), change.get("per"), change.get("strategy"))
            switched = pace[2] is not None and type(pace[2]) is not type(before.strategy)
            if any(item is not None for item in pace):
                rules.update(now, pace[0], None if pace[1] is None else Fraction(pace[1]), pace[2])
            generation += 1
            assert await controller.update(**change) == generation
            if switched:
                # No credit comes from a new strategy; jobs it started at once only lower it.
                assert controller.snapshot().available_credits <= before.available_credits
        elif closing is None:
            mode: Any = close_mode
            closing = asyncio.create_task(controller.aclose(mode=mode))
        await driver.step()
        assert clock.pending_timers <= 1  # one sleeper serves every timer
        if controller.snapshot().queued and not isinstance(quota, ManualQuota) and closing is None:
            assert clock.pending_timers == 1

    for _ in range(40):
        await clock.advance(5)
        driver.release_all()
        await settle()
    stuck = controller.snapshot().queued
    assert not stuck or isinstance(quota, ManualQuota)  # no stalled queue
    if closing is None:
        closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    else:
        await controller.aclose(mode="cancel-pending")
    await closing
    results = await asyncio.gather(*driver.tasks.values(), return_exceptions=True)
    for name, result in zip(driver.tasks, results, strict=True):
        if result == name:
            assert name in driver.started
        elif isinstance(result, asyncio.CancelledError):
            assert name in cancelled
        else:
            assert isinstance(result, (JobCancelledError, ControllerClosedError)), (name, result)
    assert sorted(spent_ids) == sorted(driver.started)  # one spend per started job
    assert_nothing_left(controller, clock)
