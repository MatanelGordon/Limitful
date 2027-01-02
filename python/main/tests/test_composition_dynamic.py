"""A dynamic group controller under its global ceiling, with `retry` inside and outside."""

import asyncio

from _core_helpers import Bench, clean_loop  # noqa: F401

import limitful
from limitful import DynamicGroupController, GroupConfig
from limitful.testing import ManualClock, settle


class Flaky:
    def __init__(self) -> None:
        self.attempts = 0

    async def __call__(self) -> str:
        self.attempts += 1
        if self.attempts == 1:
            raise ConnectionError("first try")
        return "done"


def _groups(
    clock: ManualClock, configured: list[str] | None = None, *, ttl: float = 100
) -> DynamicGroupController:
    def configure(key: str) -> GroupConfig:
        if configured is not None:
            configured.append(key)
        return GroupConfig.rate(2, max_queued=5)

    return DynamicGroupController(
        configure_group=configure,
        idle_time_to_live=ttl,
        max_active_groups=5,
        global_concurrency=1,
        clock=clock,
    )


# D-261, DGC-018: the retrying job keeps the ceiling through its backoff.
async def test_an_inner_retry_holds_the_global_ceiling(clock: ManualClock) -> None:
    flaky, bench = Flaky(), Bench()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    async with _groups(clock) as groups:
        first = asyncio.create_task(groups.run(retrying, group="a"))
        await settle()
        other = asyncio.create_task(groups.run(bench.job, "b", group="b"))
        await clock.advance(9)
        assert (flaky.attempts, bench.started) == (1, [])
        await clock.advance(1)
        assert await first == "done"
        bench.release("b")
        assert await other == "b"


# RD-013, INV-6, DGC-018: with the retry outside, another group uses the ceiling meanwhile.
async def test_an_outer_retry_frees_the_global_ceiling(clock: ManualClock) -> None:
    flaky, bench = Flaky(), Bench()
    async with _groups(clock) as groups:
        retrying = limitful.retry(attempts=2, delay=10, clock=clock)(
            groups.wrap(flaky, group_by=lambda: "a")
        )
        first = asyncio.create_task(retrying())
        await settle()
        other = asyncio.create_task(groups.run(bench.job, "b", group="b"))
        await clock.advance(10)
        assert (bench.started, flaky.attempts) == (["b"], 1)
        bench.release("b")
        assert await first == "done"
        await other
        assert bench.peak == 1


# QA-009, RD-007: cancelled while waiting for the ceiling or in backoff, nothing runs later.
async def test_cancel_under_the_ceiling(clock: ManualClock) -> None:
    flaky, bench = Flaky(), Bench()
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    async with _groups(clock) as groups:
        first = asyncio.create_task(groups.run(retrying, group="a"))
        await settle()
        waiting = asyncio.create_task(groups.run(bench.job, "never", group="b"))
        last = asyncio.create_task(groups.run(bench.job, "last", group="c"))
        await settle()
        waiting.cancel()
        await settle()
        assert waiting.cancelled()
        first.cancel()
        await settle()
        assert first.cancelled()
        assert bench.started == ["last"]
        bench.release("last")
        await last
        await clock.advance(10)
        assert flaky.attempts == 1


# DGC-011: a group whose job is in an inner backoff is busy, however long that lasts.
async def test_an_inner_backoff_longer_than_the_idle_ttl_keeps_the_group(
    clock: ManualClock,
) -> None:
    configured: list[str] = []
    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(Flaky())
    async with _groups(clock, configured, ttl=5) as groups:
        job = asyncio.create_task(groups.run(retrying, group="a"))
        await settle()
        await clock.advance(9)
        assert groups.snapshot().active_groups == 1
        await clock.advance(1)
        assert await job == "done"
    assert configured == ["a"]


# DGC-034, DGC-009: with the retry outside the group is idle in backoff, so it may be
# evicted and the next attempt configures it again.
async def test_an_outer_backoff_longer_than_the_idle_ttl_recreates_the_group(
    clock: ManualClock,
) -> None:
    configured: list[str] = []
    flaky = Flaky()
    async with _groups(clock, configured, ttl=5) as groups:
        retrying = limitful.retry(attempts=2, delay=10, clock=clock)(
            groups.wrap(flaky, group_by=lambda: "a")
        )
        job = asyncio.create_task(retrying())
        await settle()
        await clock.advance(5)
        assert groups.snapshot().active_groups == 0
        await clock.advance(5)
        assert await job == "done"
    assert configured == ["a", "a"]
