"""`slot`, `deduplicate_by` and `share_job_by` on `GroupedRateController`."""

import asyncio

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _surface_helpers import ticks

from limitful import (
    AlreadyQueuedError,
    CallCoalesced,
    Group,
    GroupedRateController,
    InvalidJobOptionsError,
    UnmatchedGroupError,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _controller(clock: ManualClock) -> GroupedRateController:
    return GroupedRateController(
        groups={"a": Group(concurrency=1), "b": Group(concurrency=1)},
        global_concurrency=2,
        clock=clock,
    )


async def test_a_slot_holds_its_groups_limit_and_the_drain_waits_for_it(
    clock: ManualClock,
) -> None:
    controller = _controller(clock)
    async with controller.slot(group="a", id="s-1") as info:
        assert (info.id, info.group) == ("s-1", "a")
        second = asyncio.create_task(controller.run(ticks, 1, group="a"))
        closing = asyncio.create_task(controller.aclose())
        await settle()
        assert not second.done() and not closing.done()
        assert controller.snapshot().groups["a"].queued == 1
    await second
    await closing
    assert clock.pending_timers == 0


async def test_a_slot_of_an_unknown_group_or_with_a_cost_is_refused(clock: ManualClock) -> None:
    controller = _controller(clock)
    with pytest.raises(UnmatchedGroupError):
        async with controller.slot(group="z"):
            pytest.fail("never granted")
    with pytest.raises(InvalidJobOptionsError):
        controller.slot(group="a", cost=1)  # type: ignore[call-arg]  # rate jobs have none
    await controller.aclose()


async def test_a_cancelled_waiting_slot_leaves_the_queue(clock: ManualClock) -> None:
    controller = _controller(clock)

    async def use() -> None:
        async with controller.slot(group="a"):
            pytest.fail("never granted")

    async with controller.slot(group="a"):
        waiting = asyncio.create_task(use())
        await settle()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert controller.snapshot().groups["a"].queued == 0
    assert controller.snapshot().in_flight == 0
    await controller.aclose()


async def test_wrapper_keys_are_per_wrapper_across_groups(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = _controller(clock)
    controller.subscribe(recorder)
    gate = asyncio.Event()
    ran: list[tuple[str, str]] = []

    async def load(plan: str, key: str) -> str:
        ran.append((plan, key))
        await gate.wait()
        return f"{plan}:{key}"

    shared = controller.wrap(
        load, group_by=lambda plan, key: plan, share_job_by=lambda plan, key: key
    )
    unique = controller.wrap(
        load, group_by=lambda plan, key: plan, deduplicate_by=lambda plan, key: key
    )
    first = asyncio.create_task(shared("a", "s"))
    await ticks(3)
    # The key is the wrapper's: a caller of another group gets the first job's result.
    second = asyncio.create_task(shared("b", "s"))
    await ticks(3)
    queued = asyncio.create_task(unique("a", "u"))
    await ticks(3)
    with pytest.raises(AlreadyQueuedError):
        await unique("b", "u")
    gate.set()
    assert [await first, await second, await queued] == ["a:s", "a:s", "a:u"]
    assert ran == [("a", "s"), ("a", "u")]
    assert [event.group for event in recorder.of_type(CallCoalesced)] == ["a"]
    await controller.aclose()


async def test_both_key_functions_at_once_are_refused(clock: ManualClock) -> None:
    controller = _controller(clock)

    async def load(key: str) -> str:
        return key

    with pytest.raises(ValueError, match="cannot be combined"):
        controller.wrap(  # type: ignore[call-overload]  # exclusive
            load,
            group_by=lambda key: "a",
            share_job_by=lambda key: key,
            deduplicate_by=lambda key: key,  # pyright: ignore[reportArgumentType]
        )
    await controller.aclose()
