"""`ThroughputController(adaptive=...)`: a policy moves the enforced rate, never the ceiling."""

import asyncio
from typing import Any

import pytest
from _adaptive_controller_helpers import (
    RefusedError,
    Script,
    backing_off,
    changes,
    classify,
    refuse,
)
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    AdaptivePolicyFailed,
    DefaultOverclockPolicy,
    EffectiveLimitChanged,
    Err,
    FixedWindow,
    LimitfulWarning,
    ManualQuota,
    OutcomeClass,
    SetCapacity,
    SlidingWindow,
    StateChanged,
    TaskFailedError,
    ThroughputController,
    TokenBucket,
    capture,
)
from limitful._options import Strategy
from limitful.testing import EventRecorder, ManualClock, settle


def _flood(api: ThroughputController, starts: Starts, count: int) -> "list[asyncio.Task[str]]":
    return [asyncio.create_task(api.run(starts.job, f"j{n}")) for n in range(count)]


async def _stop(api: ThroughputController, tasks: "list[asyncio.Task[str]]") -> None:
    await api.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, return_exceptions=True)


# AC-001: without `adaptive=` the classifier is never asked and nothing samples.
async def test_without_a_policy_nothing_adapts(clock: ManualClock, recorder: EventRecorder) -> None:
    asked: list[Exception] = []

    def spy(error: Exception) -> OutcomeClass:
        asked.append(error)
        return "overloaded"

    async with ThroughputController(
        4, 1.0, strategy=SlidingWindow(), classify=spy, clock=clock
    ) as api:
        api.subscribe(recorder)
        await capture(api.run(refuse, "overloaded"))
        assert clock.pending_timers == 0
        assert api.snapshot().effective_limit == 4
    assert asked == []
    assert recorder.of_type(EffectiveLimitChanged) == []


# AC-002, AC-010, AC-011: pressure lowers the rate that starts are held to.
async def test_pressure_lowers_the_enforced_rate(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(
        4, 10.0, strategy=FixedWindow(), adaptive=backing_off(), classify=classify, clock=clock
    ) as api:
        api.subscribe(recorder)
        await capture(api.run(refuse, "throttled"))
        tasks = _flood(api, starts, 4)
        await clock.advance(1.0)
        assert changes(recorder) == [(4, 2, "downstream-pressure")]
        assert api.snapshot().effective_limit == 2
        assert api.snapshot().limit == 4
        assert len(starts.log) == 3  # started before the rate fell; nothing is revoked
        await clock.advance(9.0)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.0, 0.0, 10.0]


# AC-011: the next window starts no more than the effective rate.
async def test_the_lower_rate_holds_in_the_next_window(clock: ManualClock) -> None:
    starts = Starts(clock)
    script = Script()
    script.answers = [SetCapacity(1, "slow-down")]
    api = ThroughputController(
        3, 5.0, strategy=FixedWindow(), adaptive=script.policy(), clock=clock
    )
    tasks = _flood(api, starts, 8)
    await clock.advance(5.0)
    await clock.advance(5.0)
    assert starts.times == [0.0, 0.0, 0.0, 5.0, 10.0]
    await _stop(api, tasks)
    assert_nothing_left(api, clock)


# AC-012, AC-015: a raise starts queued work at once and is announced before it starts.
async def test_a_raise_dispatches_after_it_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    script = Script()
    script.answers = [SetCapacity(3, "go")]
    api = ThroughputController(
        3, 10.0, strategy=SlidingWindow(), adaptive=script.policy(nominal=1), clock=clock
    )
    api.subscribe(recorder)
    assert api.snapshot().effective_limit == 1  # it starts at nominal, not at the ceiling
    tasks = _flood(api, starts, 4)
    await settle()
    assert starts.times == [0.0]
    await clock.advance(1.0)
    assert starts.times == [0.0, 1.0, 1.0]
    kinds = [type(event).__name__ for event in recorder.events]
    changed = kinds.index("EffectiveLimitChanged")
    assert kinds[changed + 1] == "JobStarted"
    assert script.samples[0].utilization == 1.0
    assert script.samples[0].queued == 3
    assert script.samples[0].maximum == 3
    await _stop(api, tasks)
    assert_nothing_left(api, clock)


# AC-004, AC-005, AC-006, AC-007, AC-008: outcomes are what the classifier says.
async def test_outcomes_reach_the_policy(clock: ManualClock) -> None:
    script = Script()
    gate = asyncio.Event()

    async def held() -> None:
        await gate.wait()

    async with ThroughputController(
        10, 60.0, strategy=SlidingWindow(), adaptive=script.policy(), classify=classify, clock=clock
    ) as api:
        running = asyncio.create_task(api.run(held))
        gone = asyncio.create_task(api.run(held))
        await settle()
        gone.cancel()
        await api.run(asyncio.sleep, 0)
        with pytest.raises(RefusedError):
            await api.run(refuse, "caller-error")
        await capture(api.run(refuse, "overloaded"))
        await clock.advance(1.0)
        assert dict(script.samples[0].outcomes) == {
            "success": 1,
            "caller-error": 1,
            "overloaded": 1,
        }
        gate.set()
        await running


# AC-009: classification never changes what the caller gets.
async def test_the_caller_still_gets_the_failure(clock: ManualClock) -> None:
    async with ThroughputController(
        4, 1.0, strategy=SlidingWindow(), adaptive=backing_off(), classify=classify, clock=clock
    ) as api:
        result = await capture(api.run(refuse, "throttled"))
        assert isinstance(result, Err) and isinstance(result.error, TaskFailedError)


# D-266 / AC-012: a proposal above the ceiling is held at the controller's number.
async def test_the_controllers_limit_is_the_hard_ceiling(clock: ManualClock) -> None:
    starts = Starts(clock)
    script = Script()
    script.answers = [SetCapacity(50, "greedy")]
    api = ThroughputController(
        3, 10.0, strategy=SlidingWindow(), adaptive=script.policy(nominal=2), clock=clock
    )
    tasks = _flood(api, starts, 6)
    await clock.advance(1.0)
    assert api.snapshot().effective_limit == 3
    assert starts.times == [0.0, 0.0, 1.0]
    await _stop(api, tasks)


# AC-026: only the enforced rate moves; quota, capacity and what may be submitted stay.
async def test_adaptation_never_touches_quota_or_capacity(clock: ManualClock) -> None:
    script = Script()
    script.answers = [SetCapacity(1, "slow-down")]
    starts = Starts(clock)
    api = ThroughputController(
        10,
        10.0,
        strategy=TokenBucket(capacity=20),
        quota=ManualQuota(capacity=100, initial_credits=100),
        adaptive=script.policy(),
        clock=clock,
    )
    first = asyncio.create_task(api.run(starts.job, "a"))
    blocker = asyncio.create_task(api.run(starts.job, "b", cost=1))
    await settle()
    await asyncio.gather(first, blocker)
    large = asyncio.create_task(api.run(starts.job, "large", cost=20))
    await clock.advance(1.0)
    snapshot = api.snapshot()
    assert (snapshot.limit, snapshot.effective_limit) == (10, 1)
    assert snapshot.strategy == TokenBucket(capacity=20)
    assert snapshot.quota is not None and snapshot.quota.capacity == 100
    assert snapshot.quota.balance == 98
    assert api.can_start_now(cost=20) is False  # accepted, not refused as too large
    await _stop(api, [large])


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=4)])
async def test_a_cost_above_the_effective_rate_does_not_stall(
    strategy: Strategy, clock: ManualClock
) -> None:
    starts = Starts(clock)
    script = Script()
    script.answers = [SetCapacity(1, "slow-down")]
    async with ThroughputController(
        4, 1.0, strategy=strategy, adaptive=script.policy(), clock=clock
    ) as api:
        await api.run(starts.job, "a", cost=4)
        costly = asyncio.create_task(api.run(starts.job, "costly", cost=3))
        for _ in range(8):
            await clock.advance(1.0)
        assert costly.done()


# AC-015: a head held only by the rate reads as fully used, so the preset can overclock.
async def test_the_preset_overclocks_a_backlog_and_returns(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    policy = DefaultOverclockPolicy(
        nominal=2,
        evaluate_every=1.0,
        enter_after=2.0,
        exit_after=2.0,
        max_duration=60.0,
        cooldown=60.0,
    )
    api = ThroughputController(4, 1.0, strategy=SlidingWindow(), adaptive=policy, clock=clock)
    api.subscribe(recorder)
    tasks = _flood(api, starts, 40)
    for _ in range(6):
        await clock.advance(1.0)
    assert [(old, new) for old, new, _ in changes(recorder)] == [(2, 4)]
    await _stop(api, tasks)
    assert api.snapshot().effective_limit == 2
    assert_nothing_left(api, clock)


# AC-015: a head held by the quota is not pressure on the rate.
async def test_a_quota_bound_backlog_is_not_saturation(clock: ManualClock) -> None:
    script = Script()
    starts = Starts(clock)
    api = ThroughputController(
        5,
        1.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=10, initial_credits=1),
        adaptive=script.policy(),
        clock=clock,
    )
    tasks = _flood(api, starts, 3)
    await clock.advance(1.0)
    await clock.advance(1.0)
    assert script.samples[-1].queued == 2
    assert script.samples[-1].utilization < 0.9
    await _stop(api, tasks)


# AC-017: a raising policy creates no credit and the limit is kept.
async def test_a_failing_policy_is_reported_and_changes_nothing(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    script = Script()
    script.answers = [RuntimeError("policy bug")]
    starts = Starts(clock)
    api = ThroughputController(
        2, 10.0, strategy=SlidingWindow(), adaptive=script.policy(), clock=clock
    )
    api.subscribe(recorder)
    tasks = _flood(api, starts, 4)
    await clock.advance(1.0)
    assert len(recorder.of_type(AdaptivePolicyFailed)) == 1
    assert starts.times == [0.0, 0.0]
    assert api.snapshot().effective_limit == 2
    await _stop(api, tasks)


# AC-017, AC-025: shutdown announces its state first and ends the overclock.
async def test_shutdown_ends_the_overclock_and_the_sampling(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    script = Script()
    script.answers = [SetCapacity(4, "go")]
    starts = Starts(clock)
    api = ThroughputController(
        4, 1.0, strategy=SlidingWindow(), adaptive=script.policy(nominal=1), clock=clock
    )
    tasks = _flood(api, starts, 12)
    await clock.advance(1.0)
    assert api.snapshot().effective_limit == 4
    api.subscribe(recorder)
    closing = asyncio.create_task(api.aclose())
    await settle()
    kinds = [type(event) for event in recorder.events]
    assert kinds.index(StateChanged) < kinds.index(EffectiveLimitChanged)
    assert api.snapshot().effective_limit == 1
    for _ in range(12):
        await clock.advance(1.0)
    await closing
    await asyncio.gather(*tasks)
    assert_nothing_left(api, clock)


# AC-016: an idle controller stops sampling.
async def test_an_idle_controller_arms_no_timer(clock: ManualClock) -> None:
    script = Script()
    async with ThroughputController(
        4, 1.0, strategy=SlidingWindow(), adaptive=script.policy(), clock=clock
    ) as api:
        assert clock.pending_timers == 0
        await api.run(asyncio.sleep, 0)
        await clock.advance(1.0)
        assert clock.pending_timers == 0
    assert script.samples == []


async def test_a_new_ceiling_moves_the_effective_limit(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    script = Script()
    starts = Starts(clock)
    async with ThroughputController(
        4, 10.0, strategy=SlidingWindow(), adaptive=script.policy(), clock=clock
    ) as api:
        api.subscribe(recorder)
        await api.update(limit=2)
        assert api.snapshot().effective_limit == 2
        tasks = _flood(api, starts, 6)
        await settle()
        assert len(starts.log) == 2
        await api.update(limit=6)
        await settle()
        assert api.snapshot().effective_limit == 6  # it follows an untouched limit
        assert len(starts.log) == 6
        await asyncio.gather(*tasks)
    assert [(old, new) for old, new, _ in changes(recorder)] == [(4, 2), (2, 6)]


async def test_a_raised_limit_never_passes_the_nominal_rate(clock: ManualClock) -> None:
    script = Script()
    starts = Starts(clock)
    api = ThroughputController(
        4, 10.0, strategy=SlidingWindow(), adaptive=script.policy(nominal=2), clock=clock
    )
    tasks = _flood(api, starts, 6)
    await settle()
    await api.update(limit=8)
    await settle()
    assert len(starts.log) == 2
    assert api.snapshot().effective_limit == 2
    await _stop(api, tasks)


def test_a_setup_without_headroom_warns(clock: ManualClock) -> None:
    with pytest.warns(LimitfulWarning, match="no room to overclock") as caught:
        ThroughputController(
            4, 1.0, strategy=SlidingWindow(), adaptive=backing_off(nominal=4), clock=clock
        )
    assert caught[0].filename == __file__


@pytest.mark.parametrize("option", ["adaptive", "classify"])
def test_a_wrong_adaptive_option_is_refused(option: str) -> None:
    options: dict[str, Any] = {option: 3}
    with pytest.raises((TypeError, ValueError)):
        ThroughputController(4, 1.0, strategy=SlidingWindow(), **options)
