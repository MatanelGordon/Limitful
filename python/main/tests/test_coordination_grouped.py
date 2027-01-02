"""`GroupedRateController(synchronization=...)`: claims that name the group and the ceiling."""

import asyncio

import pytest
from _coordination_helpers import FakeScope
from _grouped_helpers import GroupBench

from limitful import (
    DeniedClaim,
    Group,
    GroupedRateController,
    InMemorySynchronization,
    JobCancelledError,
)
from limitful._synchronization import GROUPED_CAPABILITIES, RATE_CAPABILITIES
from limitful.testing import ManualClock, settle

_GROUPS = {
    "a": Group(concurrency=2, max_queued=10),
    "b": Group(concurrency=3, max_queued=10),
}


def _scope(*, live: int = 1) -> FakeScope:
    scope = FakeScope(live=live)
    scope.capabilities = GROUPED_CAPABILITIES
    return scope


def _start(
    controller: GroupedRateController, bench: GroupBench, *names: str
) -> list[asyncio.Task[str]]:
    return [asyncio.create_task(controller.run(bench.job, n, group=n[0])) for n in names]


async def _finish(bench: GroupBench, tasks: list[asyncio.Task[str]]) -> None:
    bench.release_all()
    await asyncio.gather(*tasks)


# SP-014: one limit claimed atomically is not enough for a group and a ceiling.
def test_a_scope_without_grouped_claims_fails_construction() -> None:
    scope = FakeScope(capabilities=RATE_CAPABILITIES)
    with pytest.raises(ValueError, match="GroupedRateController requires 'atomic-grouped-claim'"):
        GroupedRateController(groups=_GROUPS, synchronization=scope)


async def test_a_claim_names_the_group_and_the_ceiling(clock: ManualClock) -> None:
    scope = _scope()
    bench = GroupBench()
    async with GroupedRateController(
        groups=_GROUPS, global_concurrency=4, synchronization=scope, clock=clock
    ) as controller:
        tasks = _start(controller, bench, "a1", "b1")
        await settle()
        assert sorted((c.group, c.limit, c.global_limit) for c in scope.claims) == [
            ("a", 2, 4),
            ("b", 3, 4),
        ]
        await _finish(bench, tasks)
    assert sorted(scope.released) == sorted(scope.claimed())


async def test_two_controllers_share_group_limits_and_ceiling(clock: ManualClock) -> None:
    bench = GroupBench()
    async with InMemorySynchronization(clock=clock) as provider:
        one, two = (
            GroupedRateController(
                groups=_GROUPS,
                global_concurrency=3,
                synchronization=provider.scope("plans"),
                clock=clock,
            )
            for _ in range(2)
        )
        async with one, two:
            names = ["a1", "a2", "a3", "b1", "b2", "b3"]
            tasks = _start(one, bench, *names[::2]) + _start(two, bench, *names[1::2])
            await settle()
            for _ in names:
                running = [n for n in bench.started if not bench.gate(n).is_set()]
                assert len(running) <= 3
                if running:
                    bench.gate(running[0]).set()
                await settle()
            await _finish(bench, tasks)
    assert sorted(bench.started) == names
    assert bench.peak == 3
    assert bench.group_peak["a"] <= 2


async def test_a_group_the_scope_denies_does_not_stall_another(clock: ManualClock) -> None:
    scope = _scope()
    scope.answers = [DeniedClaim(retry="when-signalled")]
    bench = GroupBench()
    async with GroupedRateController(
        groups=_GROUPS, synchronization=scope, clock=clock
    ) as controller:
        tasks = _start(controller, bench, "a1")
        await settle()
        tasks += _start(controller, bench, "b1")
        await settle()
        assert bench.started == ["b1"]
        scope.signal()
        await settle()
        assert bench.started == ["b1", "a1"]
        await _finish(bench, tasks)


async def test_an_outage_runs_on_the_share_of_the_group_and_of_the_ceiling(
    clock: ManualClock,
) -> None:
    scope = _scope(live=2)
    scope.error = OSError("gone")
    bench = GroupBench()
    async with GroupedRateController(
        groups={"a": Group(concurrency=4, max_queued=10), "b": Group(concurrency=4, max_queued=10)},
        global_concurrency=6,
        synchronization=scope,
        clock=clock,
    ) as controller:
        tasks = _start(controller, bench, "a1", "a2", "a3", "b1", "b2", "b3")
        await settle()
        assert bench.peak == 3  # the ceiling of 6, shared by two
        assert bench.group_peak["a"] <= 2
        snapshot = controller.snapshot().groups["a"]
        assert snapshot.synchronization.state == "degraded"
        assert snapshot.synchronization.local_share == 2
        scope.error = None
        await _finish(bench, tasks)


async def test_a_job_waiting_for_its_claim_can_be_cancelled_by_close(clock: ManualClock) -> None:
    scope = _scope()
    scope.hold = asyncio.Event()
    bench = GroupBench()
    controller = GroupedRateController(groups=_GROUPS, synchronization=scope, clock=clock)
    tasks = _start(controller, bench, "a1", "b1")
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert not closing.done()  # the claims are still on the wire
    scope.hold.set()
    await closing
    for task in tasks:
        with pytest.raises(JobCancelledError):
            await task
    assert bench.started == []
    assert sorted(scope.released) == sorted(scope.claimed())
