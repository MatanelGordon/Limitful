"""No key in any error, no scheduler left behind, bounded sweeps, shutdown errors."""

import asyncio
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, LateClock, build, noop, rate

from limitful import (
    DynamicGroupController,
    GroupConfig,
    GroupEvicted,
    InvalidJobOptionsError,
    LimitfulEvent,
    SlidingWindow,
    Wait,
)
from limitful._dynamic._controller import EXPIRY_SLICE
from limitful.testing import ManualClock, settle

SECRET = "sk-live-4e1d"


def members(controller: DynamicGroupController) -> int:
    """How many schedulers the dispatcher still holds."""
    inner: Any = controller
    return len(inner._dispatcher._members)


def bad_config(kind: str, other: ManualClock) -> GroupConfig:
    if kind == "throughput":
        return GroupConfig.throughput(1, 1.0, strategy=SlidingWindow(), max_queued=1)
    if kind == "clock":
        return GroupConfig.rate(1, max_queued=1, clock=other)
    if kind == "raises":
        raise KeyError("no policy")
    wrong: Any = None
    return wrong  # type: ignore[no-any-return]  # what an untyped caller can do


# A scheduler attaches itself when built, so a refused config must not build one.
@pytest.mark.parametrize("kind", ["throughput", "clock", "raises", "nonsense"])
async def test_a_refused_config_leaves_no_scheduler_behind(kind: str, clock: ManualClock) -> None:
    other = ManualClock()
    controller = build(lambda key: bad_config(kind, other), clock=clock)

    for _ in range(3):
        with pytest.raises(Exception, match="."):
            await controller.run(noop, group=SECRET)

    assert members(controller) == 0
    await controller.aclose()


async def test_eviction_and_shutdown_leave_no_scheduler_behind(clock: ManualClock) -> None:
    controller = build(clock=clock)
    await controller.run(noop, group="a")
    assert members(controller) == 1
    await clock.advance(TTL)
    assert members(controller) == 0
    await controller.run(noop, group="b")
    await controller.aclose()
    assert members(controller) == 0


def leaks(error: BaseException) -> bool:
    return SECRET in str(error) or SECRET in repr(error) or SECRET in str(error.args)


async def test_no_error_shows_the_key(clock: ManualClock) -> None:
    """Keys are often credentials: no message, `str()` or `repr()` may contain one."""
    bench = Bench()
    other = ManualClock()

    def configure(key: str) -> GroupConfig:
        kind = key.removeprefix(SECRET)
        if kind in ("-throughput", "-clock", "-raises", "-nonsense"):
            return bad_config(kind[1:], other)
        overflow = Wait(max_waiting=1) if kind == "-waiting" else None
        if overflow is not None:
            return GroupConfig.rate(1, max_queued=1, overflow=overflow)
        return GroupConfig.rate(1, max_queued=1, queue_wait_timeout=1.0, execution_timeout=2.0)

    controller = build(configure, clock=clock, max_active_groups=2)
    errors: list[BaseException] = []

    async def attempt(group: str, **options: Any) -> None:
        run: Any = controller.run
        try:
            await run(bench.job, group, group=group, **options)
        except BaseException as error:
            errors.append(error)

    for kind in ("-throughput", "-clock", "-raises", "-nonsense"):
        await attempt(SECRET + kind)
    full = [spawn(controller.run(bench.job, str(n), group=SECRET)) for n in range(2)]
    waiting = [spawn(controller.run(bench.job, str(n), group=f"{SECRET}-waiting")) for n in "abc"]
    await settle()
    await attempt(SECRET)  # queue full
    await attempt(f"{SECRET}-waiting")  # waiting room full
    await attempt(f"{SECRET}-new")  # too many groups
    await attempt(SECRET, cost=1)
    await attempt(SECRET.encode())  # type: ignore[arg-type]  # not a str at all
    await attempt(SECRET, priority="high")
    await clock.advance(1.0)  # queue-wait timeout
    await clock.advance(1.0)  # execution timeout
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    await attempt(SECRET)  # closed
    await closing
    for task in [*full, *waiting]:
        error = task.exception()
        assert error is not None
        errors.append(error)
    with pytest.raises(InvalidJobOptionsError) as query:
        build(configure).can_start_now(SECRET, cost=-1)
    errors.append(query.value)

    assert len(errors) == 17
    assert [type(e).__name__ for e in errors if leaks(e)] == []


def batch_sizes(controller: DynamicGroupController) -> list[int]:
    """How many groups each uninterrupted stretch of the loop evicted."""
    sizes: list[int] = []
    open_ = [False]

    def listen(event: LimitfulEvent) -> None:
        if not isinstance(event, GroupEvicted):
            return
        if not open_[0]:
            open_[0] = True
            sizes.append(0)
            asyncio.get_running_loop().call_soon(open_.__setitem__, 0, False)
        sizes[-1] += 1

    controller.subscribe(listen)
    return sizes


# Evicting 100,000 groups in one call would stop the loop for a third of a second.
async def test_many_expired_groups_are_evicted_in_bounded_slices(clock: ManualClock) -> None:
    count = 2 * EXPIRY_SLICE + 5
    controller = build(rate(1), clock=clock, max_active_groups=count)
    for n in range(count):
        await controller.run(noop, group=f"g{n}")
    sizes = batch_sizes(controller)

    await clock.advance(TTL)

    assert sizes == [EXPIRY_SLICE, EXPIRY_SLICE, 5]
    assert controller.snapshot().active_groups == 0
    assert clock.pending_timers == 0
    await controller.aclose()


async def test_the_sweep_before_a_refusal_is_one_slice_too() -> None:
    clock = LateClock()
    count = EXPIRY_SLICE + 5
    controller = DynamicGroupController(
        configure_group=rate(1), idle_time_to_live=TTL, max_active_groups=count, clock=clock
    )
    for n in range(count):
        await controller.run(noop, group=f"g{n}")
    sizes = batch_sizes(controller)
    clock.time = TTL

    assert await controller.run(noop, group="newcomer") == "done"

    assert sizes == [EXPIRY_SLICE]
    await controller.aclose()


async def test_a_failure_while_disposing_reaches_the_aclose_caller() -> None:
    controller = build()
    await controller.run(noop, group="a")
    failure = RuntimeError("a child did not close")

    def dispose() -> None:
        raise failure

    inner: Any = controller
    inner._table.dispose = dispose

    with pytest.raises(RuntimeError) as info:
        await controller.aclose()

    assert info.value is failure
