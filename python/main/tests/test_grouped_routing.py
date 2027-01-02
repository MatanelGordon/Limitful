"""Which group takes a submission, and what the constructor and `wrap` refuse."""

import asyncio
import functools
from collections.abc import Callable
from enum import StrEnum
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _grouped_helpers import GroupBench, opened

from limitful import (
    ControllerClosedError,
    Group,
    GroupedRateController,
    InMemorySynchronization,
    InvalidJobOptionsError,
    JobInfo,
    JobRejected,
    JobStarted,
    UnmatchedGroupError,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle

GROUPS = {"premium": Group(concurrency=2), "free": Group(concurrency=1)}


async def _echo(value: str, *, suffix: str = "") -> str:
    return value + suffix


def _by_value(value: str, *, suffix: str = "") -> str:
    return value


def _free() -> str:
    return "free"


def _started_groups(recorder: EventRecorder) -> list[str | None]:
    return [event.group for event in recorder.of_type(JobStarted)]


# GRC-004: a job is governed by the limit of the group its arguments route to.
async def test_group_by_sees_the_call_arguments_and_its_group_limits_the_job() -> None:
    bench = GroupBench()
    seen: list[tuple[str, int]] = []

    def plan(name: str, weight: int = 1) -> str:
        seen.append((name, weight))
        return "free" if name.startswith("f") else "premium"

    async def work(name: str, weight: int = 1) -> str:
        return await bench.job(name)

    async with opened(bench, GroupedRateController(groups=GROUPS)) as limits:
        routed = limits.wrap(work, group_by=plan)
        calls = [asyncio.create_task(routed(name)) for name in ("f1", "f2", "p1", "p2", "p3")]
        calls.append(asyncio.create_task(routed("p4", weight=7)))
        await settle()
        assert (bench.now["f"], bench.now["p"]) == (1, 2)
        bench.release_all()
        await asyncio.gather(*calls)
    assert seen[-1] == ("p4", 7)
    assert (bench.group_peak["f"], bench.group_peak["p"]) == (1, 2)


# GRC-004: `run` takes the group by name.
async def test_run_puts_the_job_in_the_named_group(recorder: EventRecorder) -> None:
    async with GroupedRateController(groups=GROUPS) as limits:
        limits.subscribe(recorder)
        assert await limits.run(_echo, "x", group="premium") == "x"
        assert await limits.run(_echo, "y", group="free") == "y"
    assert _started_groups(recorder) == ["premium", "free"]


# GRC-005: an unmatched name goes to the default group.
async def test_an_unmatched_name_goes_to_the_default_group(recorder: EventRecorder) -> None:
    async with GroupedRateController(groups=GROUPS, default_group="free") as limits:
        limits.subscribe(recorder)
        routed = limits.wrap(_echo, group_by=_by_value)
        assert await routed("trial") == "trial"
        assert await limits.run(_echo, "x", group="enterprise") == "x"
        assert await limits.run(_echo, "x", group="") == "x"
        assert await routed("premium") == "premium"
    assert _started_groups(recorder) == ["free", "free", "free", "premium"]


# GRC-006: an unmatched name with no default group is refused before anything is queued.
async def test_an_unmatched_name_without_a_default_group_is_refused(
    recorder: EventRecorder,
) -> None:
    calls = 0

    async def work(plan: str) -> None:
        nonlocal calls
        calls += 1

    async with GroupedRateController(groups=GROUPS, name="plans") as limits:
        limits.subscribe(recorder)
        with pytest.raises(UnmatchedGroupError) as info:
            await limits.run(work, "trial", group="trial", id="job-7")
        with pytest.raises(UnmatchedGroupError):
            await limits.wrap(work, group_by=lambda plan: plan)("trial")
        with pytest.raises(UnmatchedGroupError):
            limits.can_start_now("trial")
        with pytest.raises(UnmatchedGroupError):
            limits.estimated_start_at("trial")
        await settle()
        snapshot = limits.snapshot()
    assert calls == 0
    assert (info.value.group, info.value.source, info.value.job_id) == ("trial", "plans", None)
    first, second = recorder.of_type(JobRejected)  # the queries announce nothing
    assert (first.reason, first.job_id, first.group, first.task_name) == (
        "unmatched-group",
        "job-7",
        None,
        "work",
    )
    assert second.reason == "unmatched-group" and second.job_id
    assert all(group.totals.rejected == 0 for group in snapshot.groups.values())


# A `group_by` that raises is the caller's bug: it propagates as it is.
async def test_a_failing_group_by_propagates_unchanged_and_queues_nothing(
    recorder: EventRecorder,
) -> None:
    broken = KeyError("no plan")

    def plan(value: str, *, suffix: str = "") -> str:
        raise broken

    async with GroupedRateController(groups=GROUPS, default_group="free") as limits:
        limits.subscribe(recorder)
        with pytest.raises(KeyError) as info:
            await limits.wrap(_echo, group_by=plan)("x")
        assert info.value is broken
        assert recorder.events == []


async def test_group_by_must_give_a_name() -> None:
    async with GroupedRateController(groups=GROUPS, default_group="free") as limits:
        numbered: Callable[..., Any] = lambda value, suffix="": 3  # noqa: E731
        with pytest.raises(TypeError, match="str"):
            await limits.wrap(_echo, group_by=numbered)("x")
        with pytest.raises(TypeError, match="str"):
            await limits.run(_echo, "x", group=None)  # type: ignore[arg-type]  # untyped caller


async def test_wrap_refuses_a_group_by_that_cannot_give_a_name() -> None:
    async def later(value: str, suffix: str = "") -> str:
        return "free"

    async with GroupedRateController(groups=GROUPS) as limits:
        with pytest.raises(TypeError, match="synchronous"):
            limits.wrap(_echo, group_by=later)  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="group_by"):
            limits.wrap(_echo, group_by="free")  # type: ignore[call-overload]


async def test_an_enum_group_name_is_its_value(recorder: EventRecorder) -> None:
    class Plan(StrEnum):
        FREE = "free"
        PREMIUM = "premium"

    async with GroupedRateController(groups={Plan.FREE: Group(concurrency=1)}) as limits:
        limits.subscribe(recorder)
        await limits.run(_echo, "x", group=Plan.FREE)
        await limits.run(_echo, "x", group="free")
        assert list(limits.snapshot().groups) == ["free"]
    assert _started_groups(recorder) == ["free", "free"]


async def test_the_running_job_knows_its_group() -> None:
    async def who() -> JobInfo | None:
        return current_job()

    async with GroupedRateController(groups=GROUPS, default_group="free", name="plans") as limits:
        info = await limits.run(who, group="unknown", id="j1")
    assert info == JobInfo("j1", "plans", "who", "free")


async def test_wrap_keeps_the_function_and_name_labels_its_events(
    recorder: EventRecorder,
) -> None:
    async def lookup(value: str) -> str:
        """Find it."""
        return value

    async with GroupedRateController(groups=GROUPS) as limits:
        limits.subscribe(recorder)
        plain = limits.wrap(lookup, group_by=lambda value: "free")
        named = limits.wrap(lookup, group_by=lambda value: "free", name="find")
        partial = limits.wrap(functools.partial(lookup, "x"), group_by=_free)
        assert (plain.__name__, plain.__doc__) == ("lookup", "Find it.")
        assert plain.__wrapped__ is lookup  # type: ignore[attr-defined]  # set by functools.wraps
        assert await plain("a") == "a"
        assert await named("b") == "b"
        assert await partial() == "x"
    assert [event.task_name for event in recorder.of_type(JobStarted)] == [
        "lookup",
        "find",
        "lookup",
    ]


async def test_submission_mistakes_are_named() -> None:
    async with GroupedRateController(groups=GROUPS) as limits:
        coroutine = _echo("x")
        with pytest.raises(TypeError, match="coroutine object"):
            await limits.run(coroutine, group="free")  # type: ignore[arg-type]
        with pytest.raises(TypeError, match="functools.partial"):
            await limits.run(_echo, "x", group="free", suffix="!")  # type: ignore[call-arg]
        with pytest.raises(TypeError, match="group"):
            await limits.run(_echo, "x")  # type: ignore[call-arg]
        with pytest.raises(TypeError, match="takes a function"):
            limits.wrap(3, group_by=lambda: "free")  # type: ignore[call-overload]
        with pytest.raises(ValueError, match="name"):
            limits.wrap(_echo, group_by=_by_value, name="")
        assert limits.snapshot().groups["free"].totals.accepted == 0


# JO-008: a grouped controller has rate groups, so it refuses a cost outright.
async def test_a_cost_is_refused_everywhere() -> None:
    async with GroupedRateController(groups=GROUPS) as limits:
        with pytest.raises(InvalidJobOptionsError, match="cost"):
            await limits.run(_echo, "x", group="free", cost=2)  # type: ignore[call-arg]
        with pytest.raises(InvalidJobOptionsError, match="cost"):
            limits.can_start_now("free", cost=2)  # type: ignore[call-arg]
        with pytest.raises(InvalidJobOptionsError, match="cost"):
            limits.estimated_start_at("free", cost=2)  # type: ignore[call-arg]
        assert limits.snapshot().groups["free"].totals.accepted == 0


# The two other features are wired later; until then they must not be silently dropped.
async def test_deduplication_and_coalescing_are_refused_by_name() -> None:
    def key(value: str, *, suffix: str = "") -> str:
        return value

    def plan(value: str, *, suffix: str = "") -> str:
        return "free"

    async with GroupedRateController(groups=GROUPS) as limits:
        with pytest.raises(ValueError, match="deduplicate_by= is not supported"):
            limits.wrap(_echo, group_by=plan, deduplicate_by=key)
        with pytest.raises(ValueError, match="share_job_by= is not supported"):
            limits.wrap(_echo, group_by=plan, share_job_by=key)
        with pytest.raises(ValueError, match="cannot be combined"):
            limits.wrap(_echo, group_by=plan, deduplicate_by=key, share_job_by=key)  # type: ignore[call-overload]
        assert not hasattr(limits, "slot")
        assert not hasattr(limits, "map")


@pytest.mark.parametrize(
    ("arguments", "error", "message"),
    [
        ({"groups": {}}, ValueError, "empty"),
        ({"groups": [("a", Group(concurrency=1))]}, TypeError, "mapping"),
        ({"groups": {"a": 1}}, TypeError, "Group"),
        ({"groups": {"": Group(concurrency=1)}}, ValueError, "empty"),
        ({"groups": GROUPS, "default_group": "gold"}, ValueError, "default_group"),
        ({"groups": GROUPS, "global_concurrency": 0}, ValueError, "global_concurrency"),
        ({"groups": GROUPS, "global_concurrency": True}, TypeError, "global_concurrency"),
        ({"groups": GROUPS, "global_concurrency": 2.5}, TypeError, "global_concurrency"),
        ({"groups": GROUPS, "graceful_shutdown_period": 0}, ValueError, "graceful"),
        ({"groups": GROUPS, "name": ""}, ValueError, "name"),
    ],
)
def test_the_configuration_is_validated_at_construction(
    arguments: dict[str, Any], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        GroupedRateController(**arguments)


def test_coordination_and_adaptation_are_refused_until_they_are_wired() -> None:
    scope = InMemorySynchronization().scope("s")
    with pytest.raises(
        ValueError, match="synchronization= is not supported for grouped controllers yet"
    ):
        GroupedRateController(groups=GROUPS, synchronization=scope)
    with pytest.raises(ValueError, match="adaptive= is not supported for grouped controllers yet"):
        GroupedRateController(groups=GROUPS, adaptive=object())  # type: ignore[arg-type]


# GRC-012: the groups are fixed at construction; nothing adds or changes one later.
async def test_the_groups_cannot_be_added_or_changed(clock: ManualClock) -> None:
    declared = {"a": Group(concurrency=1, max_queued=3)}
    limits = GroupedRateController(
        groups=declared,
        default_group="a",
        global_concurrency=4,
        graceful_shutdown_period=2,
        clock=clock,
        name="fixed",
    )
    declared["b"] = Group(concurrency=9)
    declared["a"] = Group(concurrency=9)
    async with limits:
        assert list(limits.snapshot().groups) == ["a"]
        assert limits.snapshot().groups["a"].concurrency == 1
        options = limits.options
        assert dict(options.groups) == {"a": Group(concurrency=1, max_queued=3)}
        with pytest.raises(TypeError):
            options.groups["b"] = Group(concurrency=1)  # type: ignore[index]
        with pytest.raises(AttributeError):
            options.global_concurrency = 5  # type: ignore[misc]
    assert (options.default_group, options.global_concurrency, options.name) == ("a", 4, "fixed")
    assert (options.graceful_shutdown_period, options.clock, options.synchronization) == (
        2,
        clock,
        None,
    )


async def test_a_name_is_generated_when_none_is_given() -> None:
    first = GroupedRateController(groups=GROUPS)
    second = GroupedRateController(groups=GROUPS)

    assert first.name.startswith("grouped-rate-controller-")
    assert first.name != second.name


async def test_a_closed_controller_refuses_before_it_routes(recorder: EventRecorder) -> None:
    limits = GroupedRateController(groups=GROUPS)
    limits.subscribe(recorder)
    await limits.aclose()

    with pytest.raises(ControllerClosedError):
        await limits.run(_echo, "x", group="free")
    with pytest.raises(ControllerClosedError):
        await limits.run(_echo, "x", group="nobody")
    assert limits.can_start_now("free") is False
    assert [(event.reason, event.group) for event in recorder.of_type(JobRejected)] == [
        ("controller-closed", "free"),
        ("controller-closed", None),
    ]
    assert limits.snapshot().groups["free"].totals.rejected == 1
