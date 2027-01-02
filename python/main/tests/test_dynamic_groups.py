"""Group creation, reuse, isolation, routing and configuration failures."""

import asyncio
import functools
import inspect
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import Configured, build, noop, rate

from limitful import (
    DynamicGroupController,
    FixedWindow,
    GroupConfig,
    GroupCreated,
    GroupResolutionError,
    InvalidJobOptionsError,
    JobInfo,
    JobRejected,
    JobStarted,
    SlidingWindow,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle

ANY_CONTROLLER: Any = DynamicGroupController
SECRET = "sk-live-9f8e7d"


# DGC-001: a first submission creates exactly one child and runs the work.
async def test_the_first_submission_creates_one_group_and_runs_the_job(
    recorder: EventRecorder,
) -> None:
    configure = Configured()
    controller = build(configure)
    controller.subscribe(recorder)

    assert await controller.run(noop, group="acme") == "done"

    assert configure.keys == ["acme"]
    assert [event.group for event in recorder.of_type(GroupCreated)] == ["acme"]
    assert controller.snapshot().active_groups == 1
    await controller.aclose()


# DGC-002: later submissions reuse the child and do not configure again.
async def test_later_submissions_reuse_the_group(recorder: EventRecorder) -> None:
    configure = Configured()
    controller = build(configure)
    controller.subscribe(recorder)

    for _ in range(5):
        await controller.run(noop, group="acme")

    assert configure.keys == ["acme"]
    assert len(recorder.of_type(GroupCreated)) == 1
    snapshot = controller.group_snapshot("acme")
    assert snapshot is not None and snapshot.totals.succeeded == 5
    await controller.aclose()


# DGC-003: concurrent first submissions share one child.
async def test_concurrent_first_submissions_share_one_group() -> None:
    bench = Bench()
    configure = Configured(rate(2))
    controller = build(configure)
    tasks = [spawn(controller.run(bench.job, str(n), group="acme")) for n in range(6)]
    await settle()

    assert configure.keys == ["acme"]
    assert bench.peak == 2  # one shared limit, not one each
    bench.release_all()
    assert await asyncio.gather(*tasks) == [str(n) for n in range(6)]
    assert bench.peak == 2
    await controller.aclose()


# DGC-004: a saturated group does not delay another one.
async def test_a_saturated_group_does_not_delay_another() -> None:
    bench = Bench()
    controller = build(rate(1))
    busy = [spawn(controller.run(bench.job, n, group="noisy")) for n in ("a", "b", "c")]
    await settle()

    other = spawn(controller.run(bench.job, "quiet", group="quiet"))
    await settle()

    assert bench.started == ["a", "quiet"]
    bench.release_all()
    await asyncio.gather(*busy, other)
    await controller.aclose()


# DGC-030: a config with no `per` is a rate group, and its limit a concurrency ceiling.
async def test_the_limit_of_a_rate_group_is_its_concurrency_ceiling() -> None:
    bench = Bench()
    controller = build(rate(2))
    jobs = [spawn(controller.run(bench.job, str(n), group="acme")) for n in range(5)]
    await settle()

    assert (bench.running, controller.snapshot().rate_groups) == (2, 1)
    bench.release_all()
    await asyncio.gather(*jobs)
    assert bench.peak == 2
    await controller.aclose()


# DGC-005: the selector runs once per submission and its result routes the work.
async def test_group_by_runs_once_per_submission_and_routes_the_work() -> None:
    seen: list[str] = []
    selected: list[str] = []

    def by_tenant(tenant: str, value: int) -> str:
        selected.append(tenant)
        return tenant

    async def work(tenant: str, value: int) -> int:
        info = current_job()
        assert info is not None and info.group is not None
        seen.append(info.group)
        return value * 2

    configure = Configured()
    controller = build(configure)
    handle = controller.wrap(work, group_by=by_tenant)

    assert [await handle("a", 1), await handle("b", 2), await handle("a", value=3)] == [2, 4, 6]
    assert selected == ["a", "b", "a"]
    assert seen == ["a", "b", "a"]
    assert configure.keys == ["a", "b"]
    await controller.aclose()


# DGC-006: a throwing selector fails the submission before any queue.
async def test_a_raising_group_by_fails_the_submission_before_any_group(
    recorder: EventRecorder,
) -> None:
    ran: list[str] = []
    failure = LookupError("no tenant header")

    def broken(tenant: str) -> str:
        raise failure

    async def work(tenant: str) -> None:
        ran.append(tenant)

    configure = Configured()
    controller = build(configure)
    controller.subscribe(recorder)
    handle = controller.wrap(work, group_by=broken)

    with pytest.raises(GroupResolutionError) as info:
        await handle("acme")

    assert info.value.__cause__ is failure
    assert info.value.source == "tenants"
    assert (configure.keys, ran) == ([], [])
    rejected = recorder.of_type(JobRejected)
    assert [(e.reason, e.group, e.task_name) for e in rejected] == [
        ("group-resolution-failed", None, "work")
    ]
    assert controller.snapshot().totals.rejected == 1
    await controller.aclose()


@pytest.mark.parametrize("result", ["", None, 7])
async def test_a_group_by_without_a_usable_name_is_a_resolution_error(result: Any) -> None:
    configure = Configured()
    controller = build(configure)
    handle = controller.wrap(noop, group_by=lambda: result)

    with pytest.raises(GroupResolutionError):
        await handle()

    assert configure.keys == []
    await controller.aclose()


async def test_group_must_be_a_non_empty_string() -> None:
    configure = Configured()
    controller = build(configure)
    run: Any = controller.run

    with pytest.raises(TypeError, match="group must be a str"):
        await run(noop, group=7)
    with pytest.raises(GroupResolutionError):
        await controller.run(noop, group="")
    with pytest.raises(TypeError, match="group"):
        await run(noop)

    assert configure.keys == []
    await controller.aclose()


async def test_a_raising_configure_group_rejects_and_is_asked_again(
    recorder: EventRecorder,
) -> None:
    limits: dict[str, int] = {}
    configure = Configured(lambda key: GroupConfig.rate(limits[key], max_queued=1))
    controller = build(configure)
    controller.subscribe(recorder)

    with pytest.raises(GroupResolutionError) as info:
        await controller.run(noop, group=SECRET)

    assert info.value.group == SECRET
    assert isinstance(info.value.__cause__, KeyError)
    assert SECRET not in str(info.value) and SECRET not in repr(info.value)
    assert controller.snapshot().active_groups == 0
    rejected = recorder.of_type(JobRejected)
    assert [(e.reason, e.group) for e in rejected] == [("group-resolution-failed", SECRET)]

    limits[SECRET] = 1
    assert await controller.run(noop, group=SECRET) == "done"
    assert configure.keys == [SECRET, SECRET]
    await controller.aclose()


async def test_configure_group_returning_nonsense_is_a_resolution_error() -> None:
    nonsense: Any = lambda key: 8  # noqa: E731
    controller = build(nonsense)

    with pytest.raises(GroupResolutionError) as info:
        await controller.run(noop, group="acme")

    assert isinstance(info.value.__cause__, TypeError)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


# The throughput gates are not wired yet: refused, never run as a concurrency limit.
async def test_a_throughput_group_is_not_supported_yet(recorder: EventRecorder) -> None:
    ran: list[str] = []

    async def work() -> None:
        ran.append("ran")

    controller = build(
        lambda key: GroupConfig.throughput(5, 1.0, strategy=SlidingWindow(), max_queued=5)
    )
    controller.subscribe(recorder)

    with pytest.raises(ValueError, match="throughput groups are not supported yet") as info:
        await controller.run(work, group=SECRET)

    assert SECRET not in str(info.value) and SECRET not in repr(info.value)
    assert ran == []
    assert controller.snapshot().active_groups == 0
    assert [e.reason for e in recorder.of_type(JobRejected)] == ["group-resolution-failed"]
    assert recorder.of_type(GroupCreated) == []
    assert controller.snapshot().totals.rejected == 1
    await controller.aclose()


async def test_the_users_own_value_error_stays_a_resolution_error() -> None:
    def configure(key: str) -> GroupConfig:
        return GroupConfig.throughput(0, 1.0, strategy=FixedWindow(), max_queued=1)

    controller = build(configure)

    with pytest.raises(GroupResolutionError) as info:
        await controller.run(noop, group="acme")

    assert isinstance(info.value.__cause__, ValueError)
    await controller.aclose()


# One dispatcher has one clock, so another one cannot be honoured and is not ignored.
async def test_a_per_group_clock_is_refused_unless_it_is_the_controllers(
    clock: ManualClock,
) -> None:
    clocks = {"same": clock, "other": ManualClock(), "none": None}
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=1, clock=clocks[key]), clock=clock
    )

    assert await controller.run(noop, group="same") == "done"
    assert await controller.run(noop, group="none") == "done"
    with pytest.raises(ValueError, match="clock"):
        await controller.run(noop, group="other")

    assert controller.snapshot().active_groups == 2
    await controller.aclose()


# D-116: a rate group spends no credits, so a cost is refused, never ignored.
async def test_cost_is_refused_by_a_rate_group(recorder: EventRecorder) -> None:
    ran: list[str] = []

    async def work() -> None:
        ran.append("ran")

    controller = build()
    controller.subscribe(recorder)

    with pytest.raises(InvalidJobOptionsError, match="cost") as info:
        await controller.run(work, group="acme", cost=1)

    assert info.value.source == "tenants"
    assert ran == []
    # The kind is only known once the group exists; it stays until its TTL.
    assert controller.snapshot().active_groups == 1
    assert recorder.of_type(JobStarted) == []
    await controller.aclose()


# JO-006: a cost that is not a positive whole number fails at submission.
@pytest.mark.parametrize(
    "options",
    [
        {"cost": 0},
        {"cost": -1},
        {"cost": 1.5},
        {"cost": float("inf")},
        {"cost": True},
        {"priority": "high"},
        {"deadline": -1},
        {"id": ""},
    ],
)
async def test_a_bad_option_creates_no_group(options: dict[str, Any]) -> None:
    configure = Configured()
    controller = build(configure)
    run: Any = controller.run

    with pytest.raises(InvalidJobOptionsError):
        await run(noop, group="acme", **options)

    assert configure.keys == []
    await controller.aclose()


async def test_run_takes_a_function_and_only_job_options() -> None:
    configure = Configured()
    controller = build(configure)
    run: Any = controller.run

    with pytest.raises(TypeError, match="coroutine object"):
        await run(noop(), group="acme")
    with pytest.raises(TypeError, match="functools.partial"):
        await run(noop, group="acme", expand=True)
    assert await controller.run(functools.partial(noop), group="acme") == "done"

    assert configure.keys == ["acme"]
    await controller.aclose()


async def test_a_job_knows_its_group_and_controller() -> None:
    async def look() -> JobInfo | None:
        return current_job()

    controller = build()
    info = await controller.run(look, group="acme", id="job-1")

    assert info == JobInfo("job-1", "tenants", "look", "acme")
    await controller.aclose()


async def test_wrap_keeps_the_function_and_labels_events(recorder: EventRecorder) -> None:
    async def work(tenant: str, *, group: str = "own keyword") -> str:
        """Work for a tenant."""
        return f"{tenant}:{group}"

    controller = build()
    controller.subscribe(recorder)

    def tenant_of(tenant: str, *, group: str = "") -> str:
        return tenant

    handle = controller.wrap(work, group_by=tenant_of, name="orders")

    assert await handle("acme", group="mine") == "acme:mine"
    assert handle.__name__ == "work"
    assert handle.__doc__ == "Work for a tenant."
    assert inspect.signature(handle) == inspect.signature(work)
    assert [e.task_name for e in recorder.of_type(JobStarted)] == ["orders"]
    await controller.aclose()


async def test_wrap_validates_its_arguments() -> None:
    controller = build()
    wrap: Any = controller.wrap

    async def by_async() -> str:
        return "x"

    with pytest.raises(TypeError, match="group_by"):
        wrap(noop)
    with pytest.raises(TypeError, match="group_by"):
        wrap(noop, group_by="acme")
    with pytest.raises(TypeError, match="synchronous"):
        wrap(noop, group_by=by_async)
    with pytest.raises(TypeError, match="function"):
        wrap("not callable", group_by=lambda: "a")
    with pytest.raises(ValueError, match="name"):
        wrap(noop, group_by=lambda: "a", name="")
    with pytest.raises(ValueError, match="deduplicate_by.*share_job_by"):
        wrap(noop, group_by=lambda: "a", deduplicate_by=lambda: 1, share_job_by=lambda: 1)
    await controller.aclose()


@pytest.mark.parametrize("option", ["deduplicate_by", "share_job_by"])
async def test_duplicate_policies_are_refused_until_they_are_wired(option: str) -> None:
    configure = Configured()
    controller = build(configure)
    wrap: Any = controller.wrap
    handle = wrap(noop, group_by=lambda: "acme", **{option: lambda: "key"})

    with pytest.raises(ValueError, match=f"{option} is not supported yet"):
        await handle()

    assert configure.keys == []
    await controller.aclose()


async def test_configure_group_may_read_the_controller() -> None:
    seen: list[tuple[int, bool, bool]] = []

    def configure(key: str) -> GroupConfig:
        seen.append(
            (
                controller.snapshot().active_groups,
                controller.group_snapshot(key) is None,
                controller.can_start_now("someone-else"),
            )
        )
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure)
    await controller.run(noop, group="acme")

    assert seen == [(0, True, True)]
    await controller.aclose()


def test_a_synchronous_configure_group_is_required() -> None:
    async def configure(key: str) -> GroupConfig:
        return GroupConfig.rate(1, max_queued=1)

    with pytest.raises(TypeError, match="synchronous"):
        ANY_CONTROLLER(configure_group=configure, idle_time_to_live=1.0, max_active_groups=1)
    with pytest.raises(TypeError, match="configure_group"):
        ANY_CONTROLLER(configure_group=8, idle_time_to_live=1.0, max_active_groups=1)


# DGC-007: construction fails without the idle time to live or the group cap.
@pytest.mark.parametrize("missing", ["configure_group", "idle_time_to_live", "max_active_groups"])
def test_the_required_options_have_no_defaults(missing: str) -> None:
    options: dict[str, Any] = {
        "configure_group": rate(),
        "idle_time_to_live": 10.0,
        "max_active_groups": 2,
    }
    del options[missing]

    with pytest.raises(TypeError, match=missing):
        ANY_CONTROLLER(**options)


# DGC-008: there is no "never expire" and no infinite group count.
@pytest.mark.parametrize(
    ("option", "value", "error"),
    [
        ("idle_time_to_live", None, TypeError),
        ("idle_time_to_live", 0, ValueError),
        ("idle_time_to_live", float("inf"), ValueError),
        ("max_active_groups", None, TypeError),
        ("max_active_groups", float("inf"), TypeError),
        ("max_active_groups", 0, ValueError),
        ("global_concurrency", 0, ValueError),
        ("global_concurrency", True, TypeError),
        ("graceful_shutdown_period", 0, ValueError),
        ("name", "", ValueError),
    ],
)
def test_an_invalid_configuration_is_refused(
    option: str, value: object, error: type[Exception]
) -> None:
    options: dict[str, Any] = {
        "configure_group": rate(),
        "idle_time_to_live": 10.0,
        "max_active_groups": 2,
        option: value,
    }

    with pytest.raises(error, match=option):
        ANY_CONTROLLER(**options)


def test_the_options_are_kept_as_given(clock: ManualClock) -> None:
    configure = rate()
    controller = DynamicGroupController(
        configure_group=configure, idle_time_to_live=60, max_active_groups=5, clock=clock
    )
    options = controller.options

    assert options.configure_group is configure
    assert (options.idle_time_to_live, options.max_active_groups) == (60, 5)
    assert options.global_concurrency is None
    assert options.graceful_shutdown_period is None
    assert options.clock is clock
    assert options.name is None
    assert controller.name.startswith("dynamic-group-controller-")
    with pytest.raises(AttributeError):
        options.max_active_groups = 9  # type: ignore[misc]  # frozen


# DGC-024: nothing runs before the first submission.
async def test_nothing_happens_before_the_first_submission(clock: ManualClock) -> None:
    configure = Configured()
    controller = build(configure, clock=clock)
    async with controller:
        await settle()
        assert configure.keys == []
        assert clock.pending_timers == 0
        assert asyncio.all_tasks() == {asyncio.current_task()}
