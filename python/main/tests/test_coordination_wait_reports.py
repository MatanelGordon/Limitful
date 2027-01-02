"""A scope whose `wait_changed()` raises is reported once per outage, never dropped."""

import asyncio
from types import CoroutineType
from typing import Any, Literal

import pytest
from _coordination_helpers import FakeScope

from limitful import (
    ControllerClosedError,
    RateController,
    SlidingWindow,
    ThroughputController,
)
from limitful.testing import ManualClock, settle

# The driver (claims before each job) and the loose share (no claim at all).
KINDS = ["rate-accurate", "rate-loose", "throughput-loose"]


class BrokenSignal(FakeScope):
    """`wait_changed()` raises while `broken` is set, and works otherwise."""

    def __init__(self, *, mode: Literal["local", "accurate", "loose"]) -> None:
        super().__init__(mode=mode)
        self.broken: Exception | None = RuntimeError("no signal")

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        if self.broken is None:
            return super().wait_changed()
        self.waits += 1
        return _fail(self.broken)  # type: ignore[return-value]  # mypy says Coroutine


async def _fail(error: Exception) -> None:
    raise error


class Rig:
    def __init__(self, kind: str, clock: ManualClock) -> None:
        self.clock = clock
        self.scope = BrokenSignal(mode="accurate" if kind == "rate-accurate" else "loose")
        self.controller: RateController | ThroughputController
        if kind == "throughput-loose":
            self.controller = ThroughputController(
                limit=100,
                per=1.0,
                strategy=SlidingWindow(),
                synchronization=self.scope,
                clock=clock,
            )
        else:
            self.controller = RateController(
                concurrency=100, synchronization=self.scope, clock=clock
            )

    async def work(self, seconds: int = 6) -> None:
        """One job a second, each arming the watch again where that is how it works."""
        for _ in range(seconds):
            await self.controller.run(asyncio.sleep, 0)
            await self.clock.advance(1.0)
        await settle()


async def _collect() -> list[dict[str, Any]]:
    seen: list[dict[str, Any]] = []
    asyncio.get_running_loop().set_exception_handler(lambda _loop, context: seen.append(context))
    return seen


@pytest.mark.parametrize("kind", KINDS)
async def test_a_failing_wait_is_reported_once(kind: str, clock: ManualClock) -> None:
    seen = await _collect()
    rig = Rig(kind, clock)

    async with rig.controller:
        await rig.work()

    assert rig.scope.waits > 1
    assert [context["exception"] for context in seen] == [rig.scope.broken]
    assert "fake" in seen[0]["message"]


@pytest.mark.parametrize("kind", KINDS)
async def test_a_wait_that_works_again_starts_a_new_outage(kind: str, clock: ManualClock) -> None:
    seen = await _collect()
    rig = Rig(kind, clock)

    async with rig.controller:
        await rig.work()
        first, rig.scope.broken = rig.scope.broken, None
        await rig.work()
        rig.scope.signal()  # a wait returns: the outage is over
        await settle()
        rig.scope.broken = second = RuntimeError("no signal again")
        rig.scope.signal()
        await rig.work()

    assert [context["exception"] for context in seen] == [first, second]


@pytest.mark.parametrize("kind", KINDS)
async def test_a_healthy_again_scope_starts_a_new_outage(kind: str, clock: ManualClock) -> None:
    seen = await _collect()
    rig = Rig(kind, clock)

    async with rig.controller:
        await rig.work()
        rig.scope.state = "degraded"
        rig.scope.error = OSError("backend gone")
        await rig.work()
        rig.scope.state, rig.scope.error = "healthy", None
        await rig.work()

    assert len(seen) == 2


@pytest.mark.parametrize("kind", KINDS)
async def test_a_closed_scope_is_not_reported(kind: str, clock: ManualClock) -> None:
    seen = await _collect()
    rig = Rig(kind, clock)
    rig.scope.broken = ControllerClosedError(source="fake")

    async with rig.controller:
        await rig.work()

    assert seen == []
