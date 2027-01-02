"""`ThroughputController(synchronization=...)`: loose scopes only, at this process's share."""

import asyncio

import pytest
from _coordination_helpers import FakeScope
from _throughput_controller_helpers import Starts

from limitful import (
    FixedWindow,
    InMemorySynchronization,
    ManualQuota,
    SlidingWindow,
    ThroughputController,
    TokenBucket,
)
from limitful.testing import ManualClock, settle


def _loose(live: int) -> FakeScope:
    return FakeScope(mode="loose", live=live)


async def _spawn(
    controller: ThroughputController, starts: Starts, *names: str
) -> list[asyncio.Task[str]]:
    tasks = [asyncio.create_task(controller.run(starts.job, name)) for name in names]
    await settle()
    return tasks


# SP-003: an accurate scope without throughput reservations fails construction (D-150).
def test_an_accurate_scope_without_reservations_is_refused() -> None:
    shared = InMemorySynchronization()
    with pytest.raises(ValueError, match="atomic-throughput-reservation"):
        ThroughputController(1, 1.0, strategy=SlidingWindow(), synchronization=shared.scope("x"))


# SP-013: authoritative coordination time is required.
def test_a_scope_without_authoritative_time_is_refused() -> None:
    scope = FakeScope()
    scope.capabilities = scope.capabilities - {"authoritative-time"}
    with pytest.raises(ValueError, match="authoritative-time"):
        ThroughputController(1, 1.0, strategy=SlidingWindow(), synchronization=scope)


def test_rate_claims_are_not_built_so_an_accurate_scope_is_refused() -> None:
    with pytest.raises(ValueError, match="loose"):
        ThroughputController(1, 1.0, strategy=SlidingWindow(), synchronization=FakeScope())


@pytest.mark.parametrize(
    ("extra", "named"),
    [
        ({"quota": ManualQuota(capacity=5, initial_credits=5)}, "quota"),
        ({"minimum_start_spacing": 1.0}, "minimum_start_spacing"),
        ({"strategy": TokenBucket(capacity=5)}, "TokenBucket"),
    ],
)
def test_limits_that_cannot_be_divided_are_refused(extra: dict[str, object], named: str) -> None:
    options: dict[str, object] = {"strategy": SlidingWindow(), **extra}
    with pytest.raises(ValueError, match=named):
        ThroughputController(4, 1.0, synchronization=_loose(2), **options)  # type: ignore[arg-type]  # mixed values


# SP-027: a job over this process's share stays queued until the window allows it.
async def test_a_loose_scope_gates_at_this_process_share(clock: ManualClock) -> None:
    scope = _loose(2)
    starts = Starts(clock)
    async with ThroughputController(
        4, 10.0, strategy=FixedWindow(), synchronization=scope, clock=clock
    ) as controller:
        tasks = await _spawn(controller, starts, "a", "b", "c")
        assert starts.names == ["a", "b"]
        snapshot = controller.snapshot()
        assert (snapshot.limit, snapshot.effective_limit, snapshot.queued) == (4, 2, 1)
        status = snapshot.synchronization
        assert (status.mode, status.live_instances, status.local_share) == ("loose", 2, 2)
        await clock.advance(10.0)
        await asyncio.gather(*tasks)
        assert starts.times == [0.0, 0.0, 10.0]
        assert scope.claims == []  # no per-item backend call
    assert clock.pending_timers == 0


async def test_a_change_of_membership_changes_the_share(clock: ManualClock) -> None:
    scope = _loose(4)
    starts = Starts(clock)
    async with ThroughputController(
        4, 10.0, strategy=SlidingWindow(), synchronization=scope, clock=clock
    ) as controller:
        tasks = await _spawn(controller, starts, "a", "b", "c")
        assert starts.names == ["a"]
        scope.live = 2
        scope.signal()
        await settle()
        assert starts.names == ["a", "b"]
        scope.live = 1
        scope.signal()
        await clock.advance(1.0)  # a signal just after another is picked up in a second
        await asyncio.gather(*tasks)
    assert clock.pending_timers == 0


# SP-019: a degraded controller keeps its divided share, and never gets the full rate.
async def test_a_degraded_scope_never_raises_the_share(clock: ManualClock) -> None:
    scope = _loose(2)
    starts = Starts(clock)
    async with ThroughputController(
        4, 10.0, strategy=SlidingWindow(), synchronization=scope, clock=clock
    ) as controller:
        tasks = await _spawn(controller, starts, "a", "b", "c")
        scope.state, scope.live = "degraded", 1
        scope.signal()
        await settle()
        assert starts.names == ["a", "b"]
        status = controller.snapshot().synchronization
        assert (status.state, status.local_share) == ("degraded", 2)
        await controller.aclose(mode="cancel-pending")
        await asyncio.gather(*tasks, return_exceptions=True)
    assert clock.pending_timers == 0


async def test_update_keeps_the_rate_divided(clock: ManualClock) -> None:
    async with ThroughputController(
        4, 10.0, strategy=SlidingWindow(), synchronization=_loose(2), clock=clock
    ) as controller:
        await controller.update(limit=10)
        assert controller.snapshot().effective_limit == 5
        with pytest.raises(ValueError, match="TokenBucket"):
            await controller.update(strategy=TokenBucket(capacity=5))
