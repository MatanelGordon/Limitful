"""Advisory queries, computed estimates and deadlines on a ThroughputController."""

import asyncio

import pytest
from _core_helpers import clean_loop, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    DeadlineUnreachableError,
    FixedWindow,
    InvalidJobOptionsError,
    JobRejected,
    ManualQuota,
    ResetQuota,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    TokenBucket,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle


# JO-013: can_start_now is true with credit free and false when it is spent.
async def test_can_start_now_follows_the_pace(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(3, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        assert controller.can_start_now(cost=3) is True
        await controller.run(starts.job, "two", cost=2)
        assert controller.can_start_now() is True
        assert controller.can_start_now(cost=2) is False
        await controller.run(starts.job, "one")
        assert controller.can_start_now() is False
        await clock.advance(1)
        assert controller.can_start_now(cost=3, priority=1, id="x", deadline=0) is True


# JO-014: a query reserves nothing: two callers may both be told yes, and the limit holds.
async def test_two_callers_told_yes_still_share_one_credit(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        assert controller.can_start_now() and controller.can_start_now()
        tasks = [spawn(controller.run(starts.job, n)) for n in ("theirs", "mine")]
        await clock.advance(1)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 1.0]


# JO-015: advisory queries never block and never change observable state.
# JO-028: a snapshot is advisory and reserves nothing.
async def test_queries_change_nothing(clock: ManualClock, recorder: EventRecorder) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        2,
        1.0,
        strategy=TokenBucket(capacity=2),
        quota=ManualQuota(capacity=9, initial_credits=9),
        clock=clock,
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await settle()
        controller.subscribe(recorder)
        before = controller.snapshot()
        for _ in range(5):
            controller.can_start_now(priority=3)
            controller.estimated_start_at(cost=2, deadline=0)
        assert controller.snapshot() == before
        assert recorder.events == [] and clock.pending_timers == 1
        await clock.advance(1)
        await asyncio.gather(*tasks)


# JO-016: the estimate is computed, and the job then starts exactly there.
@pytest.mark.parametrize(
    "strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=3, initial_tokens=1)]
)
@pytest.mark.parametrize("cost", [1, 2, 3])
async def test_the_estimate_is_when_the_job_starts(
    strategy: FixedWindow | SlidingWindow | TokenBucket, cost: int, clock: ManualClock
) -> None:
    starts = Starts(clock)
    async with ThroughputController(3, 2.0, strategy=strategy, clock=clock) as controller:
        await clock.advance(0.25)
        tasks = [spawn(controller.run(starts.job, str(n), cost=1 + n % 3)) for n in range(5)]
        await settle()
        estimate = controller.estimated_start_at(cost=cost)
        assert estimate is not None and estimate.basis == "computed"
        assert estimate.starts_in == pytest.approx(estimate.at - clock.now())
        tasks.append(spawn(controller.run(starts.job, "probe", cost=cost)))
        await clock.advance(20)
        await asyncio.gather(*tasks)
        assert dict(starts.log)["probe"] == pytest.approx(estimate.at, abs=1e-8)
        idle = controller.estimated_start_at(cost=cost)
        assert idle is not None and (idle.at, idle.starts_in) == (clock.now(), 0.0)


# JO-016: pacing is part of the computation.
async def test_the_estimate_includes_pacing_and_quota(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        10,
        1.0,
        strategy=SlidingWindow(),
        smooth=True,
        quota=ResetQuota(capacity=3, credits=3, every=60),
        clock=clock,
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(2)]
        await settle()
        soon = controller.estimated_start_at()
        assert soon is not None and soon.at == pytest.approx(0.2)
        tasks.append(spawn(controller.run(starts.job, "third")))
        await settle()
        later = controller.estimated_start_at()
        assert later is not None and later.at == pytest.approx(60.0)
        await clock.advance(1)
        await asyncio.gather(*tasks)


# D-114: nothing will replenish a manual quota, so there is no estimate to give, and no
# deadline can be called unreachable.
async def test_an_unknown_start_is_not_invented(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        1,
        1.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=1, initial_credits=0),
        clock=clock,
    ) as controller:
        assert controller.estimated_start_at() is None
        assert controller.can_start_now() is False
        late = spawn(controller.run(starts.job, "late", deadline=5))
        await clock.advance(5)
        with pytest.raises(TimedOutError) as info:
            await late
        assert info.value.stage == "queue-wait"
        assert starts.log == []
        assert_nothing_left(controller, clock)


# D-114: callers waiting outside a full queue go first, and no limit counts them.
async def test_there_is_no_estimate_while_callers_wait_for_the_queue(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        1, 1.0, strategy=SlidingWindow(), max_queued=1, overflow=Wait(max_waiting=2), clock=clock
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(2)]
        await settle()
        estimate = controller.estimated_start_at()
        assert estimate is not None and estimate.at == 2.0
        tasks.append(spawn(controller.run(starts.job, "waiting")))
        await settle()
        assert controller.estimated_start_at() is None
        await clock.advance(1)
        await clock.advance(1)
        await asyncio.gather(*tasks)


# JO-018: a deadline that provably cannot be met is rejected at submission.
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
async def test_a_deadline_before_the_next_credit_is_rejected_at_once(
    strategy: FixedWindow | SlidingWindow | TokenBucket,
    clock: ManualClock,
    recorder: EventRecorder,
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=strategy, clock=clock) as controller:
        controller.subscribe(recorder)
        await controller.run(starts.job, "first")
        with pytest.raises(DeadlineUnreachableError) as info:
            await controller.run(starts.job, "late", id="late-1", deadline=9.999)
        assert info.value.source == controller.name
        assert [(e.job_id, e.reason) for e in recorder.of_type(JobRejected)] == [
            ("late-1", "deadline-unreachable")
        ]
        assert clock.pending_timers == 0 and controller.snapshot().queued == 0
        assert controller.snapshot().totals.rejected == 1
        assert starts.names == ["first"]


# JO-018: the jobs ahead count towards the proof.
async def test_the_queue_ahead_counts_towards_the_deadline(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await settle()
        with pytest.raises(DeadlineUnreachableError):
            await controller.run(starts.job, "late", deadline=3.5)
        urgent = spawn(controller.run(starts.job, "urgent", deadline=1, priority=1))
        await clock.advance(4)
        await asyncio.gather(urgent, *tasks)
        assert starts.names == ["0", "urgent", "1", "2", "3"]


# A deadline is the latest acceptable start, so a credit that arrives exactly then counts.
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=1)])
@pytest.mark.parametrize("ahead", [0, 1])
async def test_a_deadline_exactly_at_the_next_credit_is_met(
    strategy: FixedWindow | SlidingWindow | TokenBucket, ahead: int, clock: ManualClock
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=strategy, clock=clock) as controller:
        await controller.run(starts.job, "first")
        tasks = [spawn(controller.run(starts.job, "ahead")) for _ in range(ahead)]
        await settle()
        due = 10.0 * (ahead + 1)
        exact = spawn(controller.run(starts.job, "exact", deadline=due))
        await clock.advance(due)
        assert await exact == "exact"
        await asyncio.gather(*tasks)
        assert starts.times[-1] == due
        assert_nothing_left(controller, clock)


# JO-020: the deadline is checked again at launch: a slower rate set after admission
# expires the job, which never starts and spends nothing.
async def test_an_admitted_job_that_can_no_longer_meet_its_deadline_never_starts(
    clock: ManualClock,
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        await controller.run(starts.job, "first")
        late = spawn(controller.run(starts.job, "late", deadline=2))
        await settle()
        await controller.update(per=30)
        await clock.advance(2)
        with pytest.raises(TimedOutError) as info:
            await late
        assert info.value.stage == "queue-wait"
        await clock.advance(100)
        assert starts.names == ["first"]
        assert controller.snapshot().available_credits == 1
        assert_nothing_left(controller, clock)


# A queued job that will expire first is not counted as ahead.
async def test_a_job_that_will_expire_does_not_push_others_past_their_deadline(
    clock: ManualClock,
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        await controller.run(starts.job, "first")
        doomed = spawn(controller.run(starts.job, "doomed", deadline=15))
        urgent = spawn(controller.run(starts.job, "urgent", priority=1))
        await settle()
        # "urgent" takes t=10, so "doomed" expires at 15 and t=20 is free for the third.
        third = spawn(controller.run(starts.job, "third", deadline=21))
        await clock.advance(20)
        assert await third == "third" and await urgent == "urgent"
        with pytest.raises(TimedOutError):
            await doomed
        assert starts.log == [("first", 0.0), ("urgent", 10.0), ("third", 20.0)]


# A reset never brings more than `credits`, so more can never start.
async def test_a_cost_above_a_reset_amount_is_refused(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        100,
        1.0,
        strategy=SlidingWindow(),
        quota=ResetQuota(capacity=5, credits=2, every=60),
        clock=clock,
    ) as controller:
        with pytest.raises(InvalidJobOptionsError, match="can never start"):
            await controller.run(starts.job, "never", cost=3)
        await controller.run(starts.job, "fits", cost=2)
