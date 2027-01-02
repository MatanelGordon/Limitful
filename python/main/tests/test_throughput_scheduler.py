"""The throughput gates on the real scheduler, under a manual clock.

No controller yet: a case id here covers the engine and the gate, and the row is
proved against the real utility when that exists.
"""

import asyncio
import itertools
import random
from collections.abc import Sequence
from functools import partial

import pytest
from _core_helpers import NO_OPTIONS, Rig, clean_loop  # noqa: F401

from limitful import (
    DeadlineUnreachableError,
    FixedWindow,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
)
from limitful._options import ParsedJobOptions, Strategy
from limitful._scheduler import Job, Query, QueueSettings, Request, Scheduler
from limitful._throughput import Blocked, Gate, ThroughputGate, build_gate
from limitful.testing import ManualClock, settle


class Starts:
    """Records when each job ran and at what cost."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self.log: list[tuple[float, int]] = []

    async def job(self, cost: int = 1) -> None:
        self.log.append((self.clock.now(), cost))


def rigged(
    clock: ManualClock, gate: Gate, queue_wait_timeout: float | None = None
) -> tuple[Rig, Scheduler]:
    rig = Rig(clock, gate)
    settings = QueueSettings(max_queued=200, queue_wait_timeout=queue_wait_timeout)
    return rig, rig.scheduler("t", settings=settings)


def submit(
    rig: Rig,
    scheduler: Scheduler,
    starts: Starts,
    cost: int = 1,
    deadline: float | None = None,
    priority: int = 0,
) -> Job:
    options = (
        NO_OPTIONS
        if cost == 1 and deadline is None and not priority
        else ParsedJobOptions(cost=cost, deadline=deadline, priority=priority)
    )
    return rig.submit(scheduler, partial(starts.job, cost), options)


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=4)])
async def test_every_queued_job_starts_within_the_limits(
    clock: ManualClock, strategy: Strategy
) -> None:
    quota = RefillQuota(capacity=20, initial_credits=10, credits=6, every=2.0)
    gate = build_gate(4, 1.0, strategy=strategy, now=0.0, minimum_start_spacing=0.05, quota=quota)
    rig, scheduler = rigged(clock, gate)
    starts = Starts(clock)
    costs = [1 + (index * 7) % 4 for index in range(20)]
    for cost in costs:
        submit(rig, scheduler, starts, cost)

    await clock.advance(40)
    await rig.close()

    assert [cost for _, cost in starts.log] == costs
    times = [when for when, _ in starts.log]
    assert all(later - earlier >= 0.05 - 1e-8 for earlier, later in itertools.pairwise(times))
    for when, _ in starts.log:
        spent = sum(cost for other, cost in starts.log if other <= when)
        assert spent <= 10 + 6 * int((when + 1e-8) // 2.0)
    assert clock.pending_timers == 0


# JO-018 (engine and gate; controller in T05b)
@pytest.mark.parametrize("leaving", ["queue-wait", "deadline"])
async def test_jobs_that_will_expire_do_not_make_a_deadline_unreachable(
    clock: ManualClock, leaving: str
) -> None:
    gate = build_gate(1, 1.0, strategy=SlidingWindow(), now=0.0)
    timed = leaving == "queue-wait"
    rig, scheduler = rigged(clock, gate, 1.5 if timed else None)
    starts = Starts(clock)
    for index in range(50):
        # A deadline is only accepted if it can be met, so each of those has to
        # overtake the ones before it.
        if timed:
            submit(rig, scheduler, starts)
        else:
            submit(rig, scheduler, starts, deadline=1.5, priority=index + 1)

    assert scheduler.earliest_start(Query()) == 2.0
    submit(rig, scheduler, starts, deadline=5.0)  # accepted
    with pytest.raises(DeadlineUnreachableError):
        submit(rig, scheduler, starts, deadline=1.9)  # provably too soon
    await clock.advance(10)
    await rig.close()

    # With a queue-wait timeout the newcomer leaves at 1.5 like the others.
    assert [when for when, _ in starts.log] == ([0.0, 1.0] if timed else [0.0, 1.0, 2.0])


async def test_a_deadline_exactly_on_a_boundary_is_kept() -> None:
    clock = ManualClock(0.7)
    gate = build_gate(1, 1.0, strategy=SlidingWindow(), now=clock.now())
    rig, scheduler = rigged(clock, gate)
    starts = Starts(clock)
    submit(rig, scheduler, starts)
    await clock.advance(0.6)
    assert clock.now() + 0.4 < 1.7  # float noise: the sum falls just short

    job = submit(rig, scheduler, starts, deadline=0.4)
    await clock.advance(1)
    await rig.close()

    assert job.error is None
    assert [when for when, _ in starts.log] == [0.7, pytest.approx(1.7, abs=2e-9)]


async def test_a_shortened_period_does_not_stall_the_queue(clock: ManualClock) -> None:
    gate = build_gate(10, 3600.0, strategy=SlidingWindow(), now=0.0)
    rig, scheduler = rigged(clock, gate)
    starts = Starts(clock)
    submit(rig, scheduler, starts)
    await clock.advance(10)
    gate.update(clock.now(), per=1.0, largest_queued_cost=0)
    rig.dispatcher.pump()
    for _ in range(100):
        submit(rig, scheduler, starts)
    await clock.advance(600)
    await settle()

    assert len(starts.log) == 101
    await rig.close()


class Ledger:
    """Passes everything to a gate and checks that each commit is closed exactly once."""

    def __init__(self, gate: ThroughputGate) -> None:
        self.gate = gate
        self.open: set[int] = set()
        self.released = 0
        self.cancelled = 0

    def check(self, request: Request, now: float) -> Blocked | None:
        return self.gate.check(request, now)

    def commit(self, request: Request, now: float) -> None:
        assert id(request) not in self.open, "committed twice"
        self.open.add(id(request))
        self.gate.commit(request, now)

    def release(self, request: Request) -> None:
        self.open.remove(id(request))  # KeyError: closed twice or never committed
        self.released += 1
        self.gate.release(request)

    def cancel(self, request: Request) -> None:
        self.open.remove(id(request))
        self.cancelled += 1
        self.gate.cancel(request)

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        return self.gate.earliest_start(request, ahead, now)


# The third job of cost 1 under two credits a second: the boundary it waits for.
BOUNDARIES: list[tuple[Strategy, float]] = [
    (FixedWindow(), 1.0),
    (SlidingWindow(), 1.0),
    (TokenBucket(capacity=2), 0.5),
]


@pytest.mark.parametrize(("strategy", "boundary"), BOUNDARIES)
async def test_a_queued_job_starts_at_its_boundary_and_not_before(
    clock: ManualClock, strategy: Strategy, boundary: float
) -> None:
    rig, scheduler = rigged(clock, build_gate(2, 1.0, strategy=strategy, now=0.0))
    starts = Starts(clock)
    for _ in range(3):
        submit(rig, scheduler, starts)
    await settle()

    await clock.advance(boundary - 3e-9)  # a boundary 1 ns ahead counts as arrived
    assert [when for when, _ in starts.log] == [0.0, 0.0]
    await clock.advance(3e-9)

    assert [when for when, _ in starts.log] == [0.0, 0.0, boundary]
    await rig.close()
    assert clock.pending_timers == 0


@pytest.mark.parametrize(("strategy", "boundary"), BOUNDARIES)
async def test_a_cancelled_queued_job_spends_nothing(
    clock: ManualClock, strategy: Strategy, boundary: float
) -> None:
    quota = ManualQuota(capacity=10, initial_credits=10)
    gate = build_gate(2, 1.0, strategy=strategy, now=0.0, quota=quota)
    ledger = Ledger(gate)
    rig, scheduler = rigged(clock, ledger)
    starts = Starts(clock)
    for cost in (1, 1, 2, 1):
        submit(rig, scheduler, starts, cost)
    await settle()

    rig.calls[2].cancel()  # the queued job of cost 2
    await clock.advance(5)

    # The last job takes the place the cancelled one would have waited for.
    assert starts.log == [(0.0, 1), (0.0, 1), (boundary, 1)]
    snapshot = gate.quota_snapshot(clock.now())
    assert snapshot is not None and snapshot.balance == 7
    assert (ledger.released, ledger.cancelled, ledger.open) == (3, 0, set[int]())
    await rig.close()


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
async def test_a_finished_job_releases_and_a_slow_one_does_not_hold_the_rate(
    clock: ManualClock, strategy: Strategy
) -> None:
    ledger = Ledger(build_gate(1, 1.0, strategy=strategy, now=0.0))
    rig, scheduler = rigged(clock, ledger)
    finish = asyncio.Event()
    started: list[float] = []

    async def slow() -> None:
        started.append(clock.now())
        await finish.wait()

    for _ in range(3):
        rig.submit(scheduler, slow)
    await clock.advance(2)

    # TC-023 (engine and gate; controller in T05b)
    assert started == [0.0, 1.0, 2.0]
    assert (len(ledger.open), ledger.released) == (3, 0)
    finish.set()
    await settle()
    assert (len(ledger.open), ledger.released) == (0, 3)
    await rig.close()


@pytest.mark.parametrize("step_count", [10, 100])
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
async def test_a_boundary_reached_by_many_small_steps_is_reached(
    clock: ManualClock, strategy: Strategy, step_count: int
) -> None:
    rig, scheduler = rigged(clock, build_gate(1, 1.0, strategy=strategy, now=0.0))
    starts = Starts(clock)
    for _ in range(4):
        submit(rig, scheduler, starts)
    await settle()

    for period in range(1, 4):
        for _ in range(step_count - 1):
            await clock.advance(1 / step_count)
        assert len(starts.log) == period
        await clock.advance(1 / step_count)
        assert len(starts.log) == period + 1

    assert [when for when, _ in starts.log] == pytest.approx([0.0, 1.0, 2.0, 3.0], abs=2e-9)
    await rig.close()


async def test_pacing_and_a_reset_quota_start_on_their_boundaries(clock: ManualClock) -> None:
    gate = build_gate(
        10,
        1.0,
        strategy=SlidingWindow(),
        now=0.0,
        minimum_start_spacing=0.3,
        quota=ResetQuota(capacity=2, credits=2, every=60.0),
    )
    rig, scheduler = rigged(clock, gate)
    starts = Starts(clock)
    for _ in range(3):
        submit(rig, scheduler, starts)
    await settle()

    await clock.advance(0.3 - 3e-9)
    assert len(starts.log) == 1
    await clock.advance(60.0 - 0.3)
    assert len(starts.log) == 2
    await clock.advance(3e-9)

    assert [when for when, _ in starts.log] == [0.0, 0.3, 60.0]
    await rig.close()
    assert clock.pending_timers == 0


@pytest.mark.parametrize("seed", range(30))
async def test_every_commit_is_closed_once_whatever_happens_to_the_job(seed: int) -> None:
    """Jobs finish, time out, are cancelled, are reserved and given back or launched."""
    rng = random.Random(seed)
    clock = ManualClock()
    strategy = (FixedWindow(), SlidingWindow(), TokenBucket(capacity=4))[seed % 3]
    gate = build_gate(
        4,
        1.0,
        strategy=strategy,
        now=0.0,
        smooth=rng.random() < 0.5,
        quota=RefillQuota(capacity=30, initial_credits=20, credits=5, every=1.0),
    )
    ledger = Ledger(gate)
    rig = Rig(clock, ledger)
    reserved: list[Job] = []
    scheduler = rig.scheduler(
        "t",
        settings=QueueSettings(max_queued=200, queue_wait_timeout=3.0, execution_timeout=2.0),
        starter=reserved.append,
    )

    async def job(duration: float) -> None:
        await clock.sleep_until(clock.now() + duration)

    for _ in range(80):
        roll = rng.random()
        if roll < 0.4:
            options = ParsedJobOptions(cost=rng.randint(1, 3))
            rig.submit(scheduler, partial(job, rng.choice([0.0, 0.5, 5.0])), options)
        elif roll < 0.5 and rig.calls:
            rng.choice(rig.calls).cancel()
        elif roll < 0.7 and reserved:
            scheduler.launch(reserved.pop(rng.randrange(len(reserved))))
        elif roll < 0.8 and reserved:
            scheduler.unreserve(reserved.pop(rng.randrange(len(reserved))))
        else:
            await clock.advance(rng.choice([0.1, 0.5, 1.5]))
        await settle()

    # Whatever is left is launched until nothing is.
    for _ in range(1000):
        while reserved:
            scheduler.launch(reserved.pop())
        if scheduler.idle:
            break
        await clock.advance(1.0)
    await rig.close()

    assert ledger.open == set[int]()
    assert ledger.released == scheduler.totals().started
    assert clock.pending_timers == 0


# D-115: the oldest job gets every 8th start, which here lets the queue pack one window tighter.
async def test_the_fairness_turn_does_not_make_a_deadline_unreachable(clock: ManualClock) -> None:
    rig, scheduler = rigged(clock, build_gate(4, 1.0, strategy=FixedWindow(), now=0.0))
    starts = Starts(clock)
    submit(rig, scheduler, starts, cost=4)  # starts at once
    submit(rig, scheduler, starts, cost=3)  # the oldest, at the lowest priority
    for cost in (4, 4, 4, 4, 4, 4, 1, 4):
        submit(rig, scheduler, starts, cost, priority=1)

    assert scheduler.earliest_start(Query(cost=4)) == 9.0
    job = submit(rig, scheduler, starts, cost=4, deadline=9.5)
    await clock.advance(20)
    await rig.close()

    assert job.error is None
    assert starts.log[-1] == (9.0, 4)


@pytest.mark.parametrize("seed", range(20))
async def test_the_jobs_ahead_are_listed_in_the_order_they_start(seed: int) -> None:
    rng = random.Random(seed)
    clock = ManualClock()
    rig, scheduler = rigged(clock, build_gate(1, 1.0, strategy=SlidingWindow(), now=0.0))
    started: list[int] = []

    async def job(name: int) -> None:
        started.append(name)

    submitted = 0
    for _ in range(rng.randint(2, 30)):
        options = ParsedJobOptions(priority=rng.randint(0, 3), id=str(submitted))
        rig.submit(scheduler, partial(job, submitted), options)
        submitted += 1
        if rng.random() < 0.2:
            await clock.advance(1.0)  # some turns are already taken
    await settle()
    waiting = submitted - len(started)
    # A job below every priority has the whole queue ahead of it.
    predicted = [int(entry.id) for entry in scheduler._ready.ahead_of(-1)]

    await clock.advance(waiting + 1)
    await rig.close()

    assert len(predicted) == waiting
    assert started[submitted - waiting :] == predicted
