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


# SP-019: under the share of the ceiling, the group that has waited gets the free slot.
async def test_an_outage_does_not_starve_a_group_under_the_ceiling_share(
    clock: ManualClock,
) -> None:
    scope = _scope(live=2)  # this instance's part of the ceiling is one
    scope.state = "degraded"
    scope.error = ConnectionError("down")
    started: list[str] = []

    async def job(name: str) -> None:
        started.append(name)
        await clock.sleep_until(clock.now() + 0.3)

    async with GroupedRateController(
        groups={"a": Group(concurrency=4), "b": Group(concurrency=4)},
        global_concurrency=2,
        synchronization=scope,
        clock=clock,
    ) as controller:
        tasks = [asyncio.create_task(controller.run(job, "a", group="a"))]
        await settle()
        tasks.append(asyncio.create_task(controller.run(job, "b", group="b")))
        await settle()
        tasks += [asyncio.create_task(controller.run(job, "a", group="a")) for _ in range(20)]
        for _ in range(12):
            await clock.advance(0.1)
            await settle()
        first = started[:3]
        for task in tasks:
            task.cancel()  # a failed assertion must not leave a drain that never ends
        await asyncio.gather(*tasks, return_exceptions=True)
    assert "b" in first, started
    assert clock.pending_timers == 0


class _SlowRelease:
    """A scope whose release takes a few loop turns to reach the backend."""

    def __init__(self, inner: object) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> object:
        return getattr(self.inner, name)

    async def release(self, claim: object) -> None:
        for _ in range(3):
            await asyncio.sleep(0)
        await self.inner.release(claim)  # type: ignore[attr-defined]


# SP-012: a claim does not overtake the release that makes room for it.
async def test_a_slow_release_does_not_starve_another_group() -> None:
    order: list[str] = []

    async def job(name: str) -> None:
        order.append(name)
        for _ in range(20):
            await asyncio.sleep(0)

    async with (
        InMemorySynchronization() as provider,
        GroupedRateController(
            groups={"a": Group(concurrency=5), "b": Group(concurrency=5)},
            global_concurrency=1,
            synchronization=_SlowRelease(provider.scope("s")),  # type: ignore[arg-type]
        ) as controller,
    ):
        tasks = [asyncio.create_task(controller.run(job, "a", group="a"))]
        await asyncio.sleep(0)
        tasks.append(asyncio.create_task(controller.run(job, "b", group="b")))
        await asyncio.sleep(0)
        tasks += [asyncio.create_task(controller.run(job, "a", group="a")) for _ in range(29)]
        await asyncio.wait_for(asyncio.gather(*tasks), 10)
    assert order.index("b") <= 3, order
