"""Construction, the three strategies, cost, and who gets to start when."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    CreditsSpent,
    FixedWindow,
    InvalidJobOptionsError,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    TokenBucket,
)
from limitful.testing import EventRecorder, ManualClock, settle


# TC-001: a caller selects the fixed window: boundaries count from activation.
# TC-002: the sliding window: a start leaves exactly one period later.
# TC-003: the token bucket: tokens come back one by one.
@pytest.mark.parametrize(
    ("strategy", "expected"),
    [
        (FixedWindow(), [0.5, 0.5, 1.0, 1.0, 2.0]),
        (SlidingWindow(), [0.5, 0.5, 1.5, 1.5, 2.5]),
        (TokenBucket(capacity=2), [0.5, 0.5, 1.0, 1.5, 2.0]),
    ],
)
async def test_jobs_start_by_the_chosen_strategy(
    strategy: FixedWindow | SlidingWindow | TokenBucket,
    expected: list[float],
    clock: ManualClock,
) -> None:
    starts = Starts(clock)
    async with ThroughputController(2, 1.0, strategy=strategy, clock=clock) as controller:
        await clock.advance(0.5)
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(5)]
        await clock.advance(5)
        assert await asyncio.gather(*tasks) == ["0", "1", "2", "3", "4"]
        assert starts.times == expected
        assert_nothing_left(controller, clock)


# TC-004: no strategy is chosen for the caller.
def test_a_strategy_is_required() -> None:
    build: Any = ThroughputController
    with pytest.raises(TypeError, match="strategy"):
        build(1, 1.0)
    with pytest.raises(TypeError, match="no default"):
        build(1, 1.0, strategy=None)
    with pytest.raises(TypeError, match="pass an instance, SlidingWindow"):
        build(1, 1.0, strategy=SlidingWindow)


@pytest.mark.parametrize(
    ("arguments", "error", "message"),
    [
        ({"limit": 0}, ValueError, "limit"),
        ({"limit": 1.5}, TypeError, "limit"),
        ({"per": 0}, ValueError, "per"),
        ({"per": "1"}, TypeError, "per"),
        ({"max_queued": 0}, ValueError, "max_queued"),
        ({"overflow": "wait"}, TypeError, "overflow"),
        ({"queue_wait_timeout": -1}, ValueError, "queue_wait_timeout"),
        ({"minimum_start_spacing": 0}, ValueError, "minimum_start_spacing"),
        ({"smooth": 1}, TypeError, "smooth"),
        ({"quota": 5}, TypeError, "quota"),
        ({"graceful_shutdown_period": 0}, ValueError, "graceful_shutdown_period"),
        ({"name": ""}, ValueError, "name"),
    ],
)
def test_configuration_is_validated_at_construction(
    arguments: dict[str, Any], error: type[Exception], message: str
) -> None:
    build: Any = ThroughputController
    values: dict[str, Any] = {"limit": 1, "per": 1.0, "strategy": SlidingWindow(), **arguments}
    with pytest.raises(error, match=message):
        build(**values)


@pytest.mark.parametrize("option", ["adaptive", "classify", "synchronization"])
def test_options_that_are_not_wired_yet_are_refused_not_ignored(option: str) -> None:
    build: Any = ThroughputController
    with pytest.raises(ValueError, match=f"{option} is not supported for ThroughputController yet"):
        build(1, 1.0, strategy=SlidingWindow(), **{option: object()})


def test_options_report_what_the_controller_was_built_with(clock: ManualClock) -> None:
    quota = ManualQuota(capacity=5, initial_credits=5)
    controller = ThroughputController(
        10,
        timedelta(minutes=1),
        strategy=TokenBucket(capacity=3),
        smooth=True,
        quota=quota,
        clock=clock,
        name="vendor",
    )
    options = controller.options
    assert (options.limit, options.per, options.strategy) == (
        10,
        timedelta(minutes=1),
        TokenBucket(capacity=3),
    )
    assert (options.smooth, options.quota, options.max_queued) == (True, quota, 1024)
    assert (options.adaptive, options.synchronization, options.classify) == (None, None, None)
    assert (controller.name, options.clock) == ("vendor", clock)
    assert controller.snapshot().per == 60.0
    assert ThroughputController(1, 1, strategy=FixedWindow()).name.startswith(
        "throughput-controller-"
    )


# TC-005: an omitted cost is 1; an explicit one is read once, at submission.
# JO-005: so are the other options; changing them afterwards changes nothing.
async def test_cost_defaults_to_one_and_is_read_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(5, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        await controller.run(starts.job, "plain")
        await controller.run(starts.job, "heavy", cost=4)
        options: dict[str, Any] = {"cost": 2, "deadline": 5}
        queued = spawn(controller.run(starts.job, "queued", **options))
        await settle()
        options.update(cost=5, deadline=0.5)  # the queued job keeps what it was submitted with
        await clock.advance(1)
        await queued
        assert [event.cost for event in recorder.of_type(CreditsSpent)] == [1, 4, 2]
        assert controller.snapshot().available_credits == 3


# TC-006: a launch spends the cost once; success, failure and a later cancel return nothing.
async def test_a_started_job_spends_once_and_gets_nothing_back(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()

    async def fail() -> None:
        raise ValueError("downstream")

    async with ThroughputController(10, 100.0, strategy=FixedWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        await controller.run(_nothing, cost=2)
        with pytest.raises(ValueError):
            await controller.run(fail, cost=3)
        cancelled = spawn(controller.run(bench.job, "cancelled", cost=4))
        await settle()
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        await settle()
        assert controller.snapshot().available_credits == 1
        assert [event.cost for event in recorder.of_type(CreditsSpent)] == [2, 3, 4]
        assert [event.remaining for event in recorder.of_type(CreditsSpent)] == [8, 5, 1]
        assert_nothing_left(controller, clock)


async def _nothing() -> None:
    return None


# TC-007: a cost that is not a positive int fails with an actionable message.
# JO-006: zero, negative, non-finite and out-of-range cost fail at submission.
@pytest.mark.parametrize(
    "cost", [0, -1, 1.5, float("nan"), float("inf"), True, "2", None, 11, 10**40]
)
async def test_a_bad_cost_is_refused_at_submission(
    cost: object, clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(10, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        options: dict[str, Any] = {"cost": cost}
        with pytest.raises(InvalidJobOptionsError, match="cost") as info:
            await controller.run(starts.job, "never", **options)
        assert info.value.source == controller.name
        with pytest.raises(InvalidJobOptionsError, match="cost"):
            controller.can_start_now(**options)
        with pytest.raises(InvalidJobOptionsError, match="cost"):
            controller.estimated_start_at(**options)
        await settle()
        assert starts.log == [] and recorder.of_type(CreditsSpent) == []
        assert controller.snapshot().totals.accepted == 0
        assert controller.snapshot().available_credits == 10


# TC-008: a cost above what can ever be held fails at submission and never queues.
# JO-007: a cost that can never be satisfied is not queued.
@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"strategy": FixedWindow()}, "limit=10"),
        ({"strategy": SlidingWindow()}, "limit=10"),
        ({"strategy": TokenBucket(capacity=4)}, "capacity=4"),
        (
            {"strategy": SlidingWindow(), "quota": ManualQuota(capacity=4, initial_credits=0)},
            "quota capacity 4",
        ),
        (
            {
                "strategy": SlidingWindow(),
                "quota": RefillQuota(capacity=4, initial_credits=0, credits=1, every=1),
            },
            "quota capacity 4",
        ),
    ],
)
async def test_a_cost_that_can_never_start_is_refused(
    options: dict[str, Any], message: str, clock: ManualClock
) -> None:
    build: Any = ThroughputController
    controller: ThroughputController = build(10, 1.0, clock=clock, **options)
    starts = Starts(clock)
    ceiling = 10 if "limit" in message else 4
    with pytest.raises(InvalidJobOptionsError, match=message) as info:
        await controller.run(starts.job, "never", cost=ceiling + 1)
    assert "can never start" in info.value.reason
    assert controller.snapshot().queued == 0
    held = spawn(controller.run(starts.job, "largest", cost=ceiling))  # the ceiling itself fits
    await settle()
    assert controller.snapshot().totals.accepted == 1
    held.cancel()
    await asyncio.gather(held, return_exceptions=True)
    await controller.aclose(mode="cancel-pending")


# TC-014: cancelling a queued job spends nothing, and the next one takes its turn.
async def test_a_cancelled_queued_job_spends_nothing(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        first = spawn(controller.run(starts.job, "first"))
        second = spawn(controller.run(starts.job, "second"))
        third = spawn(controller.run(starts.job, "third"))
        await settle()
        second.cancel()
        await clock.advance(1)
        await asyncio.gather(first, third)
        with pytest.raises(asyncio.CancelledError):
            await second
        assert starts.log == [("first", 0.0), ("third", 1.0)]
        assert len(recorder.of_type(CreditsSpent)) == 2
        await clock.advance(1)
        assert_nothing_left(controller, clock)


# TC-015: a queue-wait expiry removes the job for good and spends nothing.
async def test_an_expired_queued_job_spends_nothing(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        2, 10.0, strategy=FixedWindow(), queue_wait_timeout=3, clock=clock
    ) as controller:
        controller.subscribe(recorder)
        await controller.run(starts.job, "spends-everything", cost=2)
        late = spawn(controller.run(starts.job, "late"))
        await clock.advance(2.999)
        assert not late.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await late
        assert info.value.stage == "queue-wait"
        await clock.advance(20)
        assert starts.names == ["spends-everything"]
        assert len(recorder.of_type(CreditsSpent)) == 1
        assert controller.snapshot().available_credits == 2
        assert_nothing_left(controller, clock)


# TC-016: priority changes the order only; pace and quota still hold everyone.
# JO-009: priority never exceeds a pace or a quota.
async def test_priority_never_bypasses_pace_or_quota(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        10,
        1.0,
        strategy=SlidingWindow(),
        minimum_start_spacing=1,
        quota=RefillQuota(capacity=2, initial_credits=2, credits=1, every=5),
        clock=clock,
    ) as controller:
        tasks = [spawn(controller.run(starts.job, "running"))]
        await settle()
        tasks += [
            spawn(controller.run(starts.job, "low", priority=-1)),
            spawn(controller.run(starts.job, "high", priority=9)),
            spawn(controller.run(starts.job, "urgent", priority=99, deadline=30)),
        ]
        await clock.advance(30)
        await asyncio.gather(*tasks)
        assert starts.log == [("running", 0.0), ("urgent", 1.0), ("high", 5.0), ("low", 10.0)]


# A queue never lets a cheaper job pass the one that is waiting for credits.
async def test_a_costly_head_is_not_overtaken(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(5, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        await controller.run(starts.job, "first", cost=3)
        heavy = spawn(controller.run(starts.job, "heavy", cost=5))
        light = spawn(controller.run(starts.job, "light", cost=1))
        await clock.advance(2)
        await asyncio.gather(heavy, light)
        assert starts.log == [("first", 0.0), ("heavy", 1.0), ("light", 2.0)]


# TC-023: throughput limits starts, not concurrency: slow jobs pile up in flight.
async def test_slow_jobs_accumulate_in_flight(clock: ManualClock) -> None:
    bench = Bench()
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(5)]
        await clock.advance(4)
        assert bench.peak == 5 and bench.running == 5
        assert controller.snapshot().in_flight == 5
        bench.release_all()
        await asyncio.gather(*tasks)
        await clock.advance(1)
        assert_nothing_left(controller, clock)


# TC-011: a minimum spacing gates the next start on its own.
async def test_starts_are_spaced(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        100, 1.0, strategy=SlidingWindow(), minimum_start_spacing=0.25, clock=clock
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await clock.advance(1)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.25, 0.5, 0.75]
        assert controller.can_start_now() is True


# Smooth pacing charges by cost; a late wake-up is never repaid as a burst. The matrix
# rows for these are blocked, so this test carries no case ID.
async def test_smooth_pacing_spreads_the_period_by_cost(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        4, 1.0, strategy=FixedWindow(), smooth=True, clock=clock
    ) as controller:
        tasks = [spawn(controller.run(starts.job, "double", cost=2))]
        tasks += [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await clock.advance(3)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.5, 0.75, 1.0]


# TC-012: a refill adds its amount at each interval, up to the capacity.
async def test_a_refill_quota_paces_the_controller(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        100,
        1.0,
        strategy=SlidingWindow(),
        quota=RefillQuota(capacity=3, initial_credits=1, credits=2, every=10),
        clock=clock,
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(4)]
        await clock.advance(20)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 10.0, 10.0, 20.0]
        await clock.advance(1000)
        quota = controller.snapshot().quota
        assert quota is not None and (quota.balance, quota.capacity) == (3, 3)
        assert_nothing_left(controller, clock)


# TC-013: a reset replaces the balance and discards what was unused.
async def test_a_reset_quota_does_not_accumulate(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        100,
        1.0,
        strategy=SlidingWindow(),
        quota=ResetQuota(capacity=5, credits=2, every=60),
        clock=clock,
    ) as controller:
        await controller.run(starts.job, "one")
        await clock.advance(120)
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await clock.advance(60)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 120.0, 120.0, 180.0]


# A quota with nothing to replenish it holds the queue until the caller adds credits.
async def test_a_manual_quota_waits_for_the_caller(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        10,
        1.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=5, initial_credits=1),
        clock=clock,
    ) as controller:
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(3)]
        await clock.advance(1_000)
        assert starts.names == ["0"]
        assert clock.pending_timers == 0  # no time will help, so nothing is armed
        assert await controller.adjust_quota(1) == 1
        await settle()
        assert starts.names == ["0", "1"]
        assert await controller.adjust_quota(100) == 5
        await asyncio.gather(*tasks)
        assert controller.snapshot().quota is not None
        assert_nothing_left(controller, clock)


# TC-019: however long the queue, one wake-up is armed, for the earliest start.
async def test_one_wake_up_serves_the_whole_queue(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        tasks = [spawn(controller.run(starts.job, str(n), priority=n % 3)) for n in range(20)]
        await settle()
        assert controller.snapshot().queued == 19
        assert clock.pending_timers == 1
        await clock.advance(1)
        assert len(starts.log) == 2 and clock.pending_timers == 1
        await clock.advance(18)
        await asyncio.gather(*tasks)
        assert clock.pending_timers == 0


class _CountingClock(ManualClock):
    def __init__(self) -> None:
        super().__init__()
        self.sleeps = 0

    async def sleep_until(self, deadline: float, /) -> None:
        self.sleeps += 1
        await super().sleep_until(deadline)


# No polling and no stall: 1,000 jobs take one timer per window and a few checks each.
@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=10)])
async def test_a_thousand_jobs_take_no_busy_loop(
    strategy: FixedWindow | SlidingWindow | TokenBucket,
) -> None:
    clock = _CountingClock()
    starts = Starts(clock)
    controller = ThroughputController(
        10, 1.0, strategy=strategy, max_queued=1_000, clock=clock, name="bulk"
    )
    gate = controller._gate
    checks = 0
    real_check = gate.check

    def check(request: Any, now: float) -> Any:
        nonlocal checks
        checks += 1
        return real_check(request, now)

    gate.check = check  # type: ignore[method-assign]  # counting how often the pump asks
    tasks = [spawn(controller.run(starts.job, str(n))) for n in range(1_000)]
    await settle()
    await clock.advance(120)
    assert all(task.done() for task in tasks)
    assert len(starts.log) == 1_000
    # A bucket refills one token at a time; the windows free ten at once.
    wake_ups = 990 if isinstance(strategy, TokenBucket) else 99
    assert wake_ups <= clock.sleeps <= wake_ups + 2
    assert checks <= 5_000
    assert starts.times[-1] == 99.0
    await controller.aclose()
    assert_nothing_left(controller, clock)
