"""Eviction never hands a throughput group a fresh allowance before it has recovered one."""

import asyncio
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    DeadlineUnreachableError,
    DynamicGroupController,
    FixedWindow,
    GroupCapacityReachedError,
    GroupConfig,
    GroupEvicted,
    InvalidJobOptionsError,
    Keep,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
    adaptive_policy,
)
from limitful.testing import EventRecorder, ManualClock, settle

TTL = 1.0


def _controller(
    clock: ManualClock, config: GroupConfig, *, max_active_groups: int = 2
) -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=lambda key: (
            GroupConfig.rate(1, max_queued=1) if key.startswith("rate") else config
        ),
        idle_time_to_live=TTL,
        max_active_groups=max_active_groups,
        clock=clock,
    )


async def _noop() -> None:
    return None


# The time to recover an allowance spent to nothing, which is longer than the TTL.
RECOVERY: dict[str, tuple[float, dict[str, Any]]] = {
    "fixed-window": (4.0, {"per": 4.0, "strategy": FixedWindow()}),
    "sliding-window": (4.0, {"per": 4.0, "strategy": SlidingWindow()}),
    "token-bucket": (10.0, {"per": 2.0, "limit": 2, "strategy": TokenBucket(capacity=10)}),
    "spacing": (7.0, {"minimum_start_spacing": 7.0}),
    "refill-quota": (
        9.0,
        {"quota": RefillQuota(capacity=5, initial_credits=5, credits=2, every=3.0)},
    ),
    "reset-quota": (6.0, {"quota": ResetQuota(capacity=5, credits=5, every=6.0)}),
    # Adapted down to 1, a smooth gap of a cost-10 job is 10 periods, not one.
    "adaptive-smooth-window": (
        10.0,
        {
            "limit": 10,
            "per": 1.0,
            "strategy": FixedWindow(),
            "smooth": True,
            "adaptive": adaptive_policy(
                lambda state, sample: (state, Keep("steady")), initial=None, evaluate_every=30.0
            ),
        },
    ),
}


def _config(limit: int = 1, per: float = 0.5, **options: Any) -> GroupConfig:
    options.setdefault("strategy", SlidingWindow())
    return GroupConfig.throughput(limit, per, max_queued=20, **options)


@pytest.mark.parametrize("name", RECOVERY)
async def test_a_throughput_group_is_kept_until_it_has_recovered(
    name: str, clock: ManualClock, recorder: EventRecorder
) -> None:
    recovery, options = RECOVERY[name]
    async with _controller(clock, _config(**options)) as controller:
        controller.subscribe(recorder)
        await controller.run(_noop, group="a")

        await clock.advance(recovery - 0.001)
        assert recorder.of_type(GroupEvicted) == []
        await clock.advance(0.001)

        assert [event.group for event in recorder.of_type(GroupEvicted)] == ["a"]
        assert clock.pending_timers == 0


async def test_a_time_to_live_longer_than_the_recovery_is_unchanged(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    async with _controller(clock, _config(per=0.5)) as controller:
        controller.subscribe(recorder)
        await controller.run(_noop, group="a")
        await clock.advance(TTL - 0.001)
        assert recorder.of_type(GroupEvicted) == []
        await clock.advance(0.001)
        assert len(recorder.of_type(GroupEvicted)) == 1


async def test_a_returning_key_gets_no_extra_token_bucket_burst(clock: ManualClock) -> None:
    starts = 0

    async def job() -> None:
        nonlocal starts
        starts += 1

    controller = _controller(clock, _config(per=1.0, strategy=TokenBucket(capacity=10)))
    async with controller:
        await asyncio.gather(*(controller.run(job, group="a") for _ in range(10)))
        await clock.advance(TTL)
        tasks = [asyncio.create_task(controller.run(job, group="a")) for _ in range(10)]
        await settle()
        assert starts == 11  # the bucket, plus the one second of refill
        await controller.aclose(mode="cancel-pending")
        await asyncio.gather(*tasks, return_exceptions=True)


async def test_a_recovering_group_is_not_evicted_to_make_room(clock: ManualClock) -> None:
    async with _controller(clock, _config(per=5.0), max_active_groups=1) as controller:
        await controller.run(_noop, group="a")
        await clock.advance(TTL)
        assert not controller.can_start_now("b")
        with pytest.raises(GroupCapacityReachedError):
            await controller.run(_noop, group="b")
        await clock.advance(4.0)
        await controller.run(_noop, group="b")


async def test_a_group_with_a_short_life_is_not_held_back_by_a_recovering_one(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    async with _controller(clock, _config(per=60.0), max_active_groups=3) as controller:
        controller.subscribe(recorder)
        await controller.run(_noop, group="slow")  # arms the one timer far ahead
        await controller.run(_noop, group="rate")

        await clock.advance(TTL)

        assert [event.group for event in recorder.of_type(GroupEvicted)] == ["rate"]
        assert clock.pending_timers == 1
        await clock.advance(60.0 - TTL)
        assert [event.group for event in recorder.of_type(GroupEvicted)] == ["rate", "slow"]


async def test_a_group_that_never_started_a_job_is_kept_for_the_time_to_live_only(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    async with _controller(clock, _config(per=3600.0), max_active_groups=1) as controller:
        controller.subscribe(recorder)
        with pytest.raises(InvalidJobOptionsError, match="can never start"):
            await controller.run(_noop, group="a", cost=2)

        await clock.advance(TTL - 0.001)
        assert recorder.of_type(GroupEvicted) == []
        await clock.advance(0.001)

        assert [event.group for event in recorder.of_type(GroupEvicted)] == ["a"]
        await controller.run(_noop, group="b")


# Below full, so a new group has to earn its first credit (60 s in all).
STARTS_BELOW_FULL: dict[str, dict[str, Any]] = {
    "empty-bucket": {"per": 60.0, "strategy": TokenBucket(capacity=1, initial_tokens=0)},
    "part-full-bucket": {
        "per": 60.0,
        "strategy": TokenBucket(capacity=2, initial_tokens=1),
        "cost": 2,
    },
    "empty-refill-quota": {
        "per": 1.0,
        "quota": RefillQuota(capacity=1, initial_credits=0, credits=1, every=60.0),
    },
    "part-full-refill-quota": {
        "per": 1.0,
        "limit": 2,
        "quota": RefillQuota(capacity=2, initial_credits=1, credits=1, every=60.0),
        "cost": 2,
    },
}


@pytest.mark.parametrize("name", STARTS_BELOW_FULL)
async def test_a_group_that_starts_below_full_is_kept_until_it_can_be_served(
    name: str, clock: ManualClock, recorder: EventRecorder
) -> None:
    options = dict(STARTS_BELOW_FULL[name])
    cost = options.pop("cost", 1)
    async with _controller(clock, _config(**options)) as controller:
        controller.subscribe(recorder)
        for _ in range(2):  # calls further apart than the TTL, none willing to wait
            with pytest.raises(DeadlineUnreachableError):
                await controller.run(_noop, group="a", cost=cost, deadline=0.0)
            await clock.advance(30.0)
        await controller.run(_noop, group="a", cost=cost, deadline=0.0)

        assert recorder.of_type(GroupEvicted) == []


@pytest.mark.parametrize(
    "options",
    [
        {"per": 3600.0, "strategy": TokenBucket(capacity=1, initial_tokens=1)},
        {"per": 1.0, "quota": RefillQuota(capacity=1, initial_credits=1, credits=1, every=3600.0)},
        {"per": 1.0, "quota": ResetQuota(capacity=5, credits=1, every=3600.0)},
    ],
    ids=["full-bucket", "full-refill-quota", "reset-quota"],
)
async def test_a_group_that_starts_full_and_never_starts_a_job_is_kept_for_the_time_to_live(
    options: dict[str, Any], clock: ManualClock, recorder: EventRecorder
) -> None:
    async with _controller(clock, _config(**options)) as controller:
        controller.subscribe(recorder)
        with pytest.raises(InvalidJobOptionsError):
            await controller.run(_noop, group="a", cost=6)
        await clock.advance(TTL)
        assert len(recorder.of_type(GroupEvicted)) == 1


async def test_a_refused_call_does_not_shorten_the_time_of_a_group_that_started(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    async with _controller(clock, _config(per=5.0)) as controller:
        controller.subscribe(recorder)
        await controller.run(_noop, group="a")
        with pytest.raises(InvalidJobOptionsError):
            await controller.run(_noop, group="a", cost=2)

        await clock.advance(5.0 - 0.001)
        assert recorder.of_type(GroupEvicted) == []
        await clock.advance(0.001)
        assert len(recorder.of_type(GroupEvicted)) == 1


# There is no per-group `adjust_quota`: a spent manual quota could never be topped up.
def test_a_dynamic_group_refuses_a_manual_quota() -> None:
    with pytest.raises(ValueError, match=r"ManualQuota.*adjust_quota"):
        _config(quota=ManualQuota(capacity=1, initial_credits=1))


@pytest.mark.parametrize(
    "options",
    [
        {"per": 1e-7},
        {"quota": RefillQuota(capacity=1, initial_credits=1, credits=1, every=1e-7)},
        {"quota": ResetQuota(capacity=1, credits=1, every=1e-7)},
    ],
)
def test_a_period_no_child_can_use_is_refused_when_the_config_is_made(
    options: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match="at least 1e-06 s"):
        _config(**options)
