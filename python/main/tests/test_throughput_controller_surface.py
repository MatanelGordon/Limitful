"""`slot`, `map`, `deduplicate_by` and `share_job_by` on `ThroughputController`."""

import asyncio

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _surface_helpers import ticks
from _throughput_controller_helpers import Starts, assert_nothing_left

from limitful import (
    AlreadyQueuedError,
    CreditsSpent,
    InvalidJobOptionsError,
    Ok,
    SlidingWindow,
    ThroughputController,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _controller(clock: ManualClock, limit: int = 2, max_queued: int = 10) -> ThroughputController:
    return ThroughputController(
        limit, 1.0, strategy=SlidingWindow(), max_queued=max_queued, clock=clock
    )


async def test_a_slot_spends_its_cost_when_it_is_granted(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = _controller(clock)
    controller.subscribe(recorder)
    entered: list[float] = []

    async def use() -> None:
        async with controller.slot(cost=2):
            entered.append(clock.now())

    first = asyncio.create_task(use())
    second = asyncio.create_task(use())
    await settle()
    assert entered == [0.0]
    await clock.advance(0.999)
    assert entered == [0.0]
    await clock.advance(0.001)
    await asyncio.gather(first, second)
    assert entered == [0.0, 1.0]
    assert [event.cost for event in recorder.of_type(CreditsSpent)] == [2, 2]
    await controller.aclose()
    assert_nothing_left(controller, clock)


async def test_a_slot_refuses_a_cost_that_could_never_start(clock: ManualClock) -> None:
    controller = _controller(clock)
    with pytest.raises(InvalidJobOptionsError):
        async with controller.slot(cost=3):
            pytest.fail("never granted")
    await controller.aclose()
    assert_nothing_left(controller, clock)


async def test_a_cancelled_waiting_slot_spends_nothing(clock: ManualClock) -> None:
    controller = _controller(clock, limit=1)
    starts = Starts(clock)
    await controller.run(starts.job, "first")

    async def use() -> None:
        async with controller.slot():
            pytest.fail("never granted")

    waiting = asyncio.create_task(use())
    await settle()
    waiting.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiting
    await clock.advance(1.0)
    assert controller.snapshot().available_credits == 1
    await controller.aclose()
    assert_nothing_left(controller, clock)


async def test_map_feeds_the_window_and_keeps_input_order(clock: ManualClock) -> None:
    controller = _controller(clock)
    starts = Starts(clock)
    results: list[str] = []

    async def consume() -> None:
        async with controller.map(starts.job, "abcde", max_pending=3) as names:
            async for name in names:
                results.append(name)

    consuming = asyncio.create_task(consume())
    await settle()
    assert starts.names == ["a", "b"]
    await clock.advance(1.0)
    await clock.advance(1.0)
    await consuming
    assert results == list("abcde")
    assert starts.times == [0.0, 0.0, 1.0, 1.0, 2.0]
    await controller.aclose()
    await clock.advance(1.0)
    assert_nothing_left(controller, clock)


async def test_map_captures_and_requires_max_pending_within_the_current_queue_bound(
    clock: ManualClock,
) -> None:
    controller = _controller(clock, max_queued=4)
    starts = Starts(clock)
    with pytest.raises(TypeError, match="max_pending"):
        controller.map(starts.job, "a")  # type: ignore[call-overload]  # it is required
    with pytest.raises(ValueError, match="max_pending"):
        controller.map(starts.job, "a", max_pending=5)
    await controller.update(max_queued=2)
    with pytest.raises(ValueError, match="max_pending"):
        controller.map(starts.job, "a", max_pending=3)
    async with controller.map(starts.job, "a", max_pending=2, capture=True) as outcomes:
        assert [outcome async for outcome in outcomes] == [Ok("a")]
    await controller.aclose()


async def test_wrapper_keys_refuse_a_queued_duplicate_and_share_one_spend(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = _controller(clock, limit=1)
    controller.subscribe(recorder)
    starts = Starts(clock)
    await controller.run(starts.job, "first")

    unique = controller.wrap(starts.job, deduplicate_by=lambda name: name)
    shared = controller.wrap(starts.job, share_job_by=lambda name: name)
    queued = asyncio.create_task(unique("u"))
    await ticks(3)
    with pytest.raises(AlreadyQueuedError):
        await unique("u")
    callers = [asyncio.create_task(shared("s")) for _ in range(3)]
    await settle()
    await clock.advance(1.0)
    await clock.advance(1.0)
    assert await queued == "u"
    assert await asyncio.gather(*callers) == ["s", "s", "s"]
    assert len(recorder.of_type(CreditsSpent)) == 3
    await controller.aclose()
    await clock.advance(1.0)
    assert_nothing_left(controller, clock)
