"""The two ceilings of a `GroupedRateController`, and which job starts next."""

import asyncio

from _core_helpers import clean_loop  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import Group, GroupedRateController
from limitful.testing import ManualClock, settle


# GRC-001: each group's in-flight count stays at or under its own limit.
async def test_each_group_stays_at_its_own_limit() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=2), "b": Group(concurrency=3)}
    async with opened(bench, GroupedRateController(groups=groups)) as limits:
        calls = submit(limits, bench, "a1", "a2", "a3", "a4", "b1", "b2", "b3", "b4", "b5")
        await settle()
        assert dict(bench.now) == {"a": 2, "b": 3}
        bench.release("a1", "b1")
        await settle()
        assert dict(bench.now) == {"a": 2, "b": 3}  # each freed slot went to its own group
        bench.release_all()
        await asyncio.gather(*calls)
    assert dict(bench.group_peak) == {"a": 2, "b": 3}


# GRC-009: a group never exceeds its limit even when it is the only group with work.
async def test_a_lone_group_never_borrows_another_groups_capacity() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=2), "b": Group(concurrency=50)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=50)) as limits:
        calls = submit(limits, bench, *(f"a{n}" for n in range(6)))
        await settle()
        assert bench.running == 2
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.group_peak["a"] == 2


# GRC-002: the global ceiling holds although every group still has room.
async def test_the_global_ceiling_holds_while_every_group_has_room() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=3), "b": Group(concurrency=3), "c": Group(concurrency=3)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=4)) as limits:
        calls = submit(limits, bench, "a1", "a2", "b1", "b2", "c1", "c2")
        await settle()
        assert bench.running == 4
        assert max(bench.now.values()) < 3
        assert limits.snapshot().in_flight == 4
        bench.release("a1")
        await settle()
        assert bench.running == 4
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.peak == 4


# GRC-003: with no global ceiling the groups reach the sum of their limits together.
async def test_without_a_global_ceiling_the_groups_reach_the_sum_of_their_limits() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=3), "b": Group(concurrency=2)}
    async with opened(bench, GroupedRateController(groups=groups)) as limits:
        calls = submit(limits, bench, "a1", "a2", "a3", "a4", "b1", "b2", "b3")
        await settle()
        assert bench.running == 5
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.peak == 5


# GRC-007: under a contended ceiling the longest-waiting job starts next, whatever its group.
async def test_the_longest_waiting_job_takes_the_freed_global_slot(clock: ManualClock) -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=2), "b": Group(concurrency=2), "c": Group(concurrency=2)}
    async with opened(
        bench, GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
    ) as limits:
        calls = submit(limits, bench, "a1")
        for name in ("c1", "b1", "a2", "b2", "c2"):
            await clock.advance(1)
            calls += submit(limits, bench, name)
        for name in ("a1", "c1", "b1", "a2", "b2", "c2"):
            await settle()
            assert bench.started[-1] == name
            bench.release(name)
        await asyncio.gather(*calls)
    assert bench.started == ["a1", "c1", "b1", "a2", "b2", "c2"]


# GRC-007: priority picks the job inside its group and changes nothing between groups: the
# turn that "a1" earned goes to the urgent "a2", and "b1" still comes before a second "a".
async def test_a_priority_newcomer_takes_its_groups_turn_not_a_later_one() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "a0", "a1", "b1")
        await settle()
        calls += submit(limits, bench, "a2", priority=5)
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.started == ["a0", "a2", "b1", "a1"]


# GRC-007: a group whose head is replaced again and again by a higher priority still gets
# its turn; another group's backlog cannot shut it out.
async def test_rising_priorities_in_one_group_cannot_cost_it_its_turn() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1, max_queued=100), "b": Group(concurrency=1, max_queued=100)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "b0", "a1", "b1", "b2")
        await settle()
        finishing = "b0"
        for step in range(2, 8):
            # A new, more urgent job in "a" and one more in "b" before each slot frees.
            calls += submit(limits, bench, f"a{step}", priority=step)
            calls += submit(limits, bench, f"b{step + 1}")
            await settle()
            bench.release(finishing)
            await settle()
            finishing = bench.started[-1]
        assert [name[0] for name in bench.started[1:3]] == ["a", "b"]
        assert sum(name[0] == "a" for name in bench.started) >= 2
        bench.release_all()
        await asyncio.gather(*calls)


# GRC-007: a withdrawn job takes one turn of its group with it, even when a more urgent job
# already started on the turn it had earned.
async def test_a_withdrawn_job_leaves_its_group_no_spare_turn() -> None:
    bench = GroupBench()
    groups = {key: Group(concurrency=1) for key in ("a", "b", "c")}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "c0", "a1")
        await settle()
        urgent = submit(limits, bench, "a2", priority=1)
        await settle()
        bench.release("c0")
        await settle()
        assert bench.started == ["c0", "a2"]  # on the turn "a1" earned
        calls[1].cancel()
        await settle()
        later = submit(limits, bench, "b1")
        await settle()
        later += submit(limits, bench, "a3")
        await settle()
        bench.release("a2")
        await settle()
        assert bench.started == ["c0", "a2", "b1"]
        bench.release_all()
        await asyncio.gather(*calls, *urgent, *later, return_exceptions=True)


# GRC-008: a group at its own limit is skipped while the others proceed.
async def test_a_full_group_is_skipped_although_its_job_waited_longest() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=2)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=2)) as limits:
        calls = submit(limits, bench, "a1", "a2")
        await settle()
        calls += submit(limits, bench, "b1", "b2")
        await settle()
        assert bench.started == ["a1", "b1"]  # "a2" is older than "b1" and stays
        bench.release("b1")
        await settle()
        assert bench.started == ["a1", "b1", "b2"]
        bench.release("a1")
        await settle()
        assert bench.started == ["a1", "b1", "b2", "a2"]
        bench.release_all()
        await asyncio.gather(*calls)


# GRC-008: a long backlog in one full group delays no other group with room.
async def test_a_backlog_in_one_group_does_not_delay_the_others() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=2)) as limits:
        calls = submit(limits, bench, *(f"a{n}" for n in range(200)))
        await settle()
        calls += submit(limits, bench, "b1")
        await settle()
        assert bench.started == ["a0", "b1"]
        bench.release_all()
        await asyncio.gather(*calls)


async def test_a_ceiling_above_every_group_limit_changes_nothing() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with opened(
        bench, GroupedRateController(groups=groups, global_concurrency=100)
    ) as limits:
        calls = submit(limits, bench, "a1", "a2", "b1", "b2")
        await settle()
        assert bench.started == ["a1", "b1"]
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.peak == 2
