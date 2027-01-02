"""`update()` and `adjust_quota()` on a running ThroughputController.

The matrix rows on rate increases and shrunk quota capacity are blocked, so no case ID
is claimed for them; the behavior chosen meanwhile is still pinned.
"""

import asyncio
from typing import Any

import pytest
from _core_helpers import clean_loop, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    ControllerClosedError,
    FixedWindow,
    ManualQuota,
    QueueFullError,
    SlidingWindow,
    ThroughputController,
    TokenBucket,
    Wait,
)
from limitful.testing import ManualClock, settle

Strategy = FixedWindow | SlidingWindow | TokenBucket


async def test_each_update_returns_the_next_generation(clock: ManualClock) -> None:
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        first = controller.snapshot().generation
        assert first == 0
        assert await controller.update(limit=2, expected_generation=first) == 1
        assert await controller.update(per=2) == 2
        assert await controller.update() == 2  # nothing was asked, so nothing changed
        assert await controller.update(expected_generation=2) == 2
        with pytest.raises(ValueError, match="stale expected_generation 1"):
            await controller.update(limit=9, expected_generation=1)
        snapshot = controller.snapshot()
        assert (snapshot.generation, snapshot.limit, snapshot.per) == (2, 2, 2.0)


async def test_raising_the_limit_starts_queued_jobs_without_back_pay(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(2, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(8)]
        await clock.advance(5)
        await controller.update(limit=5)
        await settle()
        assert starts.times == [0.0, 0.0, 5.0, 5.0, 5.0]  # 5 minus the 2 still counted
        await clock.advance(10)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.0, 5.0, 5.0, 5.0, 10.0, 10.0, 15.0]


async def test_lowering_the_limit_revokes_nothing_already_started(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(3, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(5)]
        await settle()
        await controller.update(limit=1)
        assert controller.snapshot().available_credits == 0
        await clock.advance(30)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.0, 0.0, 10.0, 20.0]


# Shortening the period takes effect for the queue.
async def test_a_shorter_period_speeds_up_the_queue(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 100.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await settle()
        await controller.update(per=1)
        await clock.advance(200)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 100.0, 101.0]  # the first still owes its old period


async def test_a_fixed_window_changes_at_its_next_boundary(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=FixedWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await clock.advance(1)
        await controller.update(limit=2, per=1)
        snapshot = controller.snapshot()
        # The configured limit and the one in force differ.
        assert (snapshot.limit, snapshot.per, snapshot.effective_limit) == (2, 1.0, 1)
        assert snapshot.synchronization.local_share == 1
        await clock.advance(9)
        assert controller.snapshot().effective_limit == 2
        await clock.advance(5)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 10.0, 10.0, 11.0]


@pytest.mark.parametrize(
    "before", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=4)], ids=repr
)
@pytest.mark.parametrize(
    "after", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=4)], ids=repr
)
async def test_changing_the_strategy_creates_no_credit(
    before: Strategy, after: Strategy, clock: ManualClock
) -> None:
    starts = Starts(clock)
    async with ThroughputController(4, 10.0, strategy=before, clock=clock) as controller:
        await clock.advance(1)
        await controller.run(starts.job, "spent", cost=3)
        assert controller.snapshot().available_credits == 1
        await controller.update(strategy=after)
        snapshot = controller.snapshot()
        assert snapshot.strategy == after
        assert snapshot.available_credits <= 1
        queued = spawn(controller.run(starts.job, "next", cost=4))
        await clock.advance(30)
        await queued
        assert starts.times[-1] > 1.0
        assert_nothing_left(controller, clock)


@pytest.mark.parametrize(
    ("change", "error", "message"),
    [
        ({"limit": 0}, ValueError, "limit"),
        ({"limit": 2.5}, TypeError, "limit"),
        ({"per": 0}, ValueError, "per"),
        ({"strategy": object()}, TypeError, "strategy"),
        ({"max_queued": 0}, ValueError, "max_queued"),
        ({"limit": 9, "max_queued": -1}, ValueError, "max_queued"),
        ({"max_queued": 9, "per": -1}, ValueError, "per"),
        ({"max_queued": 9, "limit": 3}, ValueError, "cost 4"),
        ({"strategy": TokenBucket(capacity=2)}, ValueError, "cost 4"),
        ({"expected_generation": -1, "limit": 9}, ValueError, "expected_generation"),
        ({"expected_generation": True, "limit": 9}, TypeError, "expected_generation"),
    ],
)
async def test_an_invalid_update_changes_nothing(
    change: dict[str, Any], error: type[Exception], message: str, clock: ManualClock
) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        5, 10.0, strategy=SlidingWindow(), max_queued=3, clock=clock
    ) as controller:
        await controller.run(starts.job, "spent", cost=2)
        queued = spawn(controller.run(starts.job, "queued", cost=4))
        await settle()
        before = controller.snapshot()
        update: Any = controller.update
        with pytest.raises(error, match=message):
            await update(**change)
        assert controller.snapshot() == before
        await clock.advance(10)
        await queued


# A waiting caller's cost counts too: it is about to be queued.
async def test_an_update_may_not_strand_a_waiting_caller(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        5, 10.0, strategy=SlidingWindow(), max_queued=1, overflow=Wait(max_waiting=1), clock=clock
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n), cost=c)) for n, c in enumerate((5, 1, 4))]
        await settle()
        assert controller.snapshot().waiting_for_queue == 1
        with pytest.raises(ValueError, match="cost 4"):
            await controller.update(limit=3)
        await clock.advance(30)
        await asyncio.gather(*tasks)


async def test_the_queue_bound_can_move_without_losing_jobs(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        1, 10.0, strategy=SlidingWindow(), max_queued=2, overflow=Wait(max_waiting=5), clock=clock
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(6)]
        await settle()
        assert controller.snapshot().waiting_for_queue == 3
        await controller.update(max_queued=4)
        snapshot = controller.snapshot()
        assert (snapshot.queued, snapshot.waiting_for_queue, snapshot.max_queued) == (4, 1, 4)
        await controller.update(max_queued=1)
        assert controller.snapshot().queued == 4  # nothing accepted is dropped
        await clock.advance(60)
        assert await asyncio.gather(*tasks) == [str(n) for n in range(6)]
        assert starts.times == [0.0, 10.0, 20.0, 30.0, 40.0, 50.0]


async def test_a_lower_queue_bound_rejects_newcomers(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await settle()
        await controller.update(max_queued=1)
        with pytest.raises(QueueFullError):
            await controller.run(starts.job, "late")
        await clock.advance(20)
        await asyncio.gather(*tasks)


# A live bucket cannot take a new starting level.
async def test_a_new_starting_level_for_a_live_bucket_is_refused(clock: ManualClock) -> None:
    async with ThroughputController(
        1, 1.0, strategy=TokenBucket(capacity=2), clock=clock
    ) as controller:
        with pytest.raises(ValueError, match="initial_tokens"):
            await controller.update(strategy=TokenBucket(capacity=2, initial_tokens=0))
        assert controller.snapshot().generation == 0


async def test_adjusting_a_quota_needs_a_quota(clock: ManualClock) -> None:
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        with pytest.raises(ValueError, match="quota="):
            await controller.adjust_quota(1)


async def test_an_adjustment_must_be_a_whole_number(clock: ManualClock) -> None:
    quota = ManualQuota(capacity=5, initial_credits=2)
    async with ThroughputController(
        1, 1.0, strategy=SlidingWindow(), quota=quota, clock=clock
    ) as controller:
        adjust: Any = controller.adjust_quota
        for bad in (1.5, True, "1"):
            with pytest.raises(TypeError, match="delta"):
                await adjust(bad)
        assert await controller.adjust_quota(-10) == 0
        assert await controller.adjust_quota(3) == 3
        assert controller.snapshot().generation == 0  # a balance is not configuration


async def test_a_closed_controller_takes_no_changes(clock: ManualClock) -> None:
    quota = ManualQuota(capacity=5, initial_credits=2)
    controller = ThroughputController(
        1, 1.0, strategy=SlidingWindow(), quota=quota, clock=clock, name="closed"
    )
    await controller.aclose()
    with pytest.raises(ControllerClosedError) as info:
        await controller.update(limit=2)
    assert info.value.source == "closed"
    with pytest.raises(ControllerClosedError):
        await controller.adjust_quota(1)


# A change made from inside a running job or a listener's own task works like any other.
async def test_a_job_may_change_its_own_controller(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 100.0, strategy=SlidingWindow(), clock=clock) as controller:

        async def widen() -> int:
            return await controller.update(limit=3)

        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(1)]
        await settle()
        queued = asyncio.create_task(controller.run(widen, priority=1))
        await settle()
        other = spawn(controller.run(starts.job, "other"))
        await clock.advance(100)
        assert await queued == 1
        await clock.advance(1)
        await asyncio.gather(other, *tasks)
        assert starts.times == [0.0, 100.0]


# A new strategy must not keep the limit of the moment it was switched in.
@pytest.mark.parametrize(("limit", "changed"), [(8, 3), (2, 6)], ids=["lowered", "raised"])
@pytest.mark.parametrize(
    ("before", "after"),
    [
        (FixedWindow(), SlidingWindow()),
        (SlidingWindow(), FixedWindow()),
        (SlidingWindow(), TokenBucket(capacity=10)),
    ],
    ids=["sliding", "fixed", "bucket"],
)
async def test_a_limit_changed_after_a_strategy_switch_is_the_one_enforced(
    before: Strategy, after: Strategy, limit: int, changed: int, clock: ManualClock
) -> None:
    starts = Starts(clock)
    controller = ThroughputController(limit, 10.0, strategy=before, clock=clock)
    await controller.update(strategy=after)
    await controller.update(limit=changed)
    await clock.advance(100)  # whatever was charged has left, and a bucket is full
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(30)]
    await settle()
    burst = 10 if isinstance(after, TokenBucket) else changed
    assert len(starts.log) == burst
    await clock.advance(10)
    assert len(starts.log) == burst + changed
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)
