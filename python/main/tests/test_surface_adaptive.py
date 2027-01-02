"""`slot` and `map` on a controller whose limit an adaptive policy moves."""

import asyncio

import pytest
from _adaptive_controller_helpers import RefusedError, backing_off, classify, refuse
from _core_helpers import clean_loop  # noqa: F401
from _surface_helpers import assert_nothing_left

from limitful import RateController
from limitful.testing import ManualClock, settle


async def test_a_slot_blocks_failure_lowers_the_limit_for_blocks_and_maps(
    clock: ManualClock,
) -> None:
    controller = RateController(8, adaptive=backing_off(), classify=classify, clock=clock)
    gate = asyncio.Event()

    async def held(item: int) -> int:
        await gate.wait()
        return item

    async def consume() -> list[int]:
        async with controller.map(held, range(12)) as results:
            return [result async for result in results]

    async with controller.slot():  # the policy is only evaluated while there is work
        with pytest.raises(RefusedError):
            async with controller.slot():
                await refuse("throttled")
        await clock.advance(1.0)
        consumer = asyncio.create_task(consume())
        await settle()
        snapshot = controller.snapshot()
        # The ceiling still sizes the window; the lowered limit decides what runs.
        assert (snapshot.effective_concurrency, snapshot.in_flight, snapshot.queued) == (4, 4, 5)
        gate.set()
        assert await consumer == list(range(12))

    await controller.aclose()
    await assert_nothing_left(controller, clock)


async def test_a_mapped_jobs_failure_reaches_the_policy(clock: ManualClock) -> None:
    controller = RateController(8, adaptive=backing_off(), classify=classify, clock=clock)

    async def throttled(item: int) -> str:
        return await refuse("throttled")

    async with controller.slot():  # the policy is only evaluated while there is work
        async with controller.map(throttled, range(1), capture=True) as results:
            async for _ in results:
                pass
        await clock.advance(1.0)
        assert controller.snapshot().effective_concurrency == 4

    await controller.aclose()
    await assert_nothing_left(controller, clock)
