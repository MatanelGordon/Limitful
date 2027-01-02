"""`slot`, `deduplicate_by` and `share_job_by` on `DynamicGroupController`."""

import asyncio

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _dynamic_helpers import TTL, rate
from _surface_helpers import ticks

from limitful import (
    AlreadyQueuedError,
    ControllerClosedError,
    DynamicGroupController,
    GroupCapacityReachedError,
    InvalidJobOptionsError,
    JobRejected,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _controller(clock: ManualClock, groups: int = 2) -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=rate(), idle_time_to_live=TTL, max_active_groups=groups, clock=clock
    )


async def test_a_group_is_not_dropped_while_a_slot_of_it_is_open(clock: ManualClock) -> None:
    controller = _controller(clock, groups=1)
    async with controller.slot(group="a") as info:
        assert info.group == "a"
        await clock.advance(TTL * 2)
        assert controller.snapshot().active_groups == 1
        with pytest.raises(GroupCapacityReachedError):
            async with controller.slot(group="b"):
                pytest.fail("no room")
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_a_slot_is_refused_for_a_cost_on_a_rate_group_and_after_close(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = _controller(clock)
    controller.subscribe(recorder)
    with pytest.raises(InvalidJobOptionsError):
        async with controller.slot(group="a", cost=1):
            pytest.fail("never granted")
    assert controller.snapshot().totals.accepted == 0
    await controller.aclose()
    with pytest.raises(ControllerClosedError):
        async with controller.slot(group="a"):
            pytest.fail("never granted")
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["controller-closed"]


async def test_a_cancelled_waiting_slot_lets_its_group_expire(clock: ManualClock) -> None:
    controller = _controller(clock)

    async def use() -> None:
        async with controller.slot(group="a"), controller.slot(group="a"):
            pytest.fail("the group has one place and this task holds it")

    waiting = asyncio.create_task(use())
    await settle()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_wrapper_keys_refuse_a_queued_duplicate_and_share_one_job(
    clock: ManualClock,
) -> None:
    controller = _controller(clock)
    gate = asyncio.Event()
    ran: list[str] = []

    async def load(group: str) -> str:
        ran.append(group)
        await gate.wait()
        return group

    shared = controller.wrap(load, group_by=lambda group: group, share_job_by=lambda group: group)
    unique = controller.wrap(load, group_by=lambda group: group, deduplicate_by=lambda group: group)
    first = asyncio.create_task(shared("a"))
    second = asyncio.create_task(shared("a"))
    await ticks(3)
    queued = asyncio.create_task(unique("a"))
    await ticks(3)
    with pytest.raises(AlreadyQueuedError):
        await unique("a")
    gate.set()
    assert [await first, await second, await queued] == ["a", "a", "a"]
    assert ran == ["a", "a"]
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


async def test_a_key_function_that_raises_leaves_a_group_that_still_expires(
    clock: ManualClock,
) -> None:
    controller = _controller(clock)

    async def load(group: str) -> str:
        return group

    def broken(group: str) -> str:
        raise LookupError(group)

    wrapped = controller.wrap(load, group_by=lambda group: group, share_job_by=broken)
    with pytest.raises(LookupError):
        await wrapped("a")
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()
    assert clock.pending_timers == 0
