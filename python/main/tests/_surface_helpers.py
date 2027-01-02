"""Loop ticks and the "nothing is left behind" check for the surface tests."""

import asyncio
from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio

from limitful import RateController
from limitful.testing import ManualClock, settle

# The ticket's sweep: every loop tick from before the grant to well after it.
TICKS = range(31)


@pytest_asyncio.fixture(params=["lazy", "eager"])
async def task_factory(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """Run a test under the default task factory and again under the eager one (3.12+)."""
    if request.param == "lazy":
        yield
        return
    eager = getattr(asyncio, "eager_task_factory", None)
    if eager is None:
        pytest.skip("eager task factories arrived in Python 3.12")
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(eager)
    try:
        yield
    finally:
        loop.set_task_factory(previous)


async def ticks(count: int) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


async def assert_nothing_left(controller: RateController, clock: ManualClock) -> None:
    """The controller holds no job, no caller and no timer."""
    await settle()
    snapshot = controller.snapshot()
    assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (0, 0, 0)
    assert clock.pending_timers == 0


async def close_within_one_settle(controller: RateController) -> None:
    """Drain, failing instead of hanging if something was leaked."""
    closing = asyncio.create_task(controller.aclose())
    await settle()
    assert closing.done(), "the drain is still waiting for a job"
    await closing


class Source:
    """An iterable that records how far it has been pulled."""

    def __init__(self, count: int) -> None:
        self.count = count
        self.pulled = 0

    def __iter__(self) -> Iterator[int]:
        for item in range(self.count):
            self.pulled += 1
            yield item


async def double(item: int) -> int:
    await asyncio.sleep(0)
    return item * 2
