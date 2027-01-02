"""The throughput gates on the real scheduler, under a manual clock.

No controller yet: a case id here covers the engine and the gate, and the row is
proved against the real utility when that exists.
"""

import itertools
from functools import partial

import pytest
from _core_helpers import NO_OPTIONS, Rig, clean_loop  # noqa: F401

from limitful import (
    DeadlineUnreachableError,
    FixedWindow,
    RefillQuota,
    SlidingWindow,
    TokenBucket,
)
from limitful._options import ParsedJobOptions, Strategy
from limitful._scheduler import Job, Query, QueueSettings, Scheduler
from limitful._throughput import ThroughputGate, build_gate
from limitful.testing import ManualClock, settle


class Starts:
    """Records when each job ran and at what cost."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self.log: list[tuple[float, int]] = []

    async def job(self, cost: int = 1) -> None:
        self.log.append((self.clock.now(), cost))


def rigged(
    clock: ManualClock, gate: ThroughputGate, queue_wait_timeout: float | None = None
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
