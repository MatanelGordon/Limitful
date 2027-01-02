"""`limitful.retry` inside and outside a grouped controller (D-261, INV-6)."""

import asyncio

from _core_helpers import clean_loop  # noqa: F401

import limitful
from limitful import Group, GroupedRateController, JobStarted
from limitful.testing import EventRecorder, ManualClock, settle

GROUPS = {"a": Group(concurrency=1), "b": Group(concurrency=1)}


class Flaky:
    """Fails its first call, then succeeds."""

    def __init__(self) -> None:
        self.attempts = 0

    async def __call__(self) -> str:
        self.attempts += 1
        if self.attempts == 1:
            raise ConnectionError("first try")
        return "done"


# D-261: a retrying function inside the controller is one job holding its group slot and its
# global slot across every attempt and the backoff between them.
async def test_an_inner_retry_holds_both_slots_through_backoff(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    flaky = Flaky()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)

    async def other() -> str:
        return "other"

    async with GroupedRateController(groups=GROUPS, global_concurrency=1, clock=clock) as limits:
        limits.subscribe(recorder)
        first = asyncio.create_task(limits.run(retrying, group="a"))
        await settle()
        second = asyncio.create_task(limits.run(other, group="b"))
        await clock.advance(9)
        assert flaky.attempts == 1
        assert limits.snapshot().groups["a"].in_flight == 1
        assert limits.snapshot().groups["b"].queued == 1
        await clock.advance(1)
        assert await first == "done"
        assert await second == "other"
    assert [event.group for event in recorder.of_type(JobStarted)] == ["a", "b"]


# INV-6: with the retry outside, no slot is held during backoff and each attempt is a new job.
async def test_an_outer_retry_holds_no_slot_during_backoff(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    flaky = Flaky()

    async def other() -> str:
        return "other"

    async with GroupedRateController(groups=GROUPS, global_concurrency=1, clock=clock) as limits:
        limits.subscribe(recorder)
        retried = limitful.retry(attempts=2, delay=10, clock=clock)(
            limits.wrap(flaky.__call__, group_by=lambda: "a")
        )
        first = asyncio.create_task(retried())
        await settle()
        assert limits.snapshot().in_flight == 0
        assert await limits.run(other, group="b") == "other"
        await clock.advance(10)
        assert await first == "done"
    assert [event.group for event in recorder.of_type(JobStarted)] == ["a", "b", "a"]
