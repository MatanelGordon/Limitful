"""Create, use and close every controller many times: nothing may stay behind.

After each batch there is no task, no clock timer and no live controller or job
argument, whatever way the work ended and however the controller was closed.
"""

import asyncio
import gc
import weakref
from collections.abc import Callable, Coroutine
from typing import Any, Literal

import pytest
from _harden_leaks_helpers import Payload, alive, assert_quiet, census, grown

from limitful import (
    DefaultOverclockPolicy,
    DynamicGroupController,
    FixedWindow,
    Group,
    GroupConfig,
    GroupedRateController,
    InMemorySynchronization,
    RateController,
    RefillQuota,
    SlidingWindow,
    Strategy,
    ThroughputController,
    TokenBucket,
    capture,
)
from limitful._scheduler import ControllerResource
from limitful.testing import ManualClock, settle

CYCLES = 4

Close = Literal["drain", "cancel-pending", "grace", "escalate", "abandoned-aclose"]
CLOSES: tuple[Close, ...] = (
    "drain",
    "cancel-pending",
    "grace",
    "escalate",
    "abandoned-aclose",
)

Submit = Callable[..., Coroutine[Any, Any, object]]
Build = Callable[[ManualClock, "float | None"], tuple[ControllerResource, Submit]]


def _adaptive() -> DefaultOverclockPolicy:
    return DefaultOverclockPolicy(
        nominal=1, enter_after=1, exit_after=1, max_duration=5, cooldown=2
    )


def rate(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
    controller = RateController(
        2,
        clock=clock,
        graceful_shutdown_period=grace,
        queue_wait_timeout=40,
        execution_timeout=30,
        max_queued=8,
    )
    return controller, controller.run


def adaptive_rate(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
    controller = RateController(
        3,
        clock=clock,
        graceful_shutdown_period=grace,
        execution_timeout=30,
        adaptive=_adaptive(),
        max_queued=8,
    )
    return controller, controller.run


def shared_rate(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
    provider = InMemorySynchronization(clock=clock)
    controller = RateController(
        2,
        clock=clock,
        graceful_shutdown_period=grace,
        execution_timeout=30,
        synchronization=provider.scope("s"),
        max_queued=8,
    )
    return controller, controller.run


def grouped(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
    provider = InMemorySynchronization(clock=clock)
    controller = GroupedRateController(
        groups={
            "a": Group(concurrency=1, max_queued=8, execution_timeout=30),
            "b": Group(concurrency=2, max_queued=8, queue_wait_timeout=40),
        },
        global_concurrency=2,
        synchronization=provider.scope("g"),
        clock=clock,
        graceful_shutdown_period=grace,
    )
    return controller, _grouped_submit(controller.run)


def dynamic(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
    def configure(key: str) -> GroupConfig:
        if key == "a":
            return GroupConfig.rate(2, max_queued=8, execution_timeout=30, adaptive=_adaptive())
        return GroupConfig.throughput(
            2, 1, strategy=SlidingWindow(), max_queued=8, queue_wait_timeout=40
        )

    controller = DynamicGroupController(
        configure_group=configure,
        idle_time_to_live=3,
        max_active_groups=4,
        global_concurrency=2,
        clock=clock,
        graceful_shutdown_period=grace,
    )
    return controller, _grouped_submit(controller.run)


def _grouped_submit(run: Callable[..., Coroutine[Any, Any, object]]) -> Submit:
    turn = 0

    def submit(fn: object, *args: object, **options: object) -> Coroutine[Any, Any, object]:
        nonlocal turn
        turn += 1
        return run(fn, *args, group="a" if turn % 2 else "b", **options)

    return submit


def _throughput(strategy: Strategy, **more: Any) -> Build:
    def build(clock: ManualClock, grace: float | None) -> tuple[ControllerResource, Submit]:
        controller = ThroughputController(
            3,
            1,
            strategy=strategy,
            clock=clock,
            graceful_shutdown_period=grace,
            queue_wait_timeout=40,
            execution_timeout=30,
            max_queued=8,
            **more,
        )
        return controller, controller.run

    return build


BUILDERS: dict[str, Build] = {
    "rate": rate,
    "rate-adaptive": adaptive_rate,
    "rate-shared": shared_rate,
    "grouped-shared": grouped,
    "dynamic": dynamic,
    "fixed-window": _throughput(FixedWindow()),
    "sliding-window": _throughput(SlidingWindow()),
    "token-bucket": _throughput(TokenBucket(capacity=3)),
    "pacing": _throughput(SlidingWindow(), smooth=True, minimum_start_spacing=0.1),
    "quota": _throughput(
        SlidingWindow(), quota=RefillQuota(credits=5, every=1, capacity=10, initial_credits=5)
    ),
    "throughput-adaptive": _throughput(FixedWindow(), adaptive=_adaptive()),
}


async def _drain_out(
    closing: "asyncio.Task[None]", gate: asyncio.Event, clock: ManualClock
) -> None:
    gate.set()
    for _ in range(200):
        await settle()
        if closing.done():
            break
        await clock.advance(1)
    await closing


async def _one_life(build: Build, how: Close) -> "list[weakref.ref[object]]":
    """One controller from construction to closed, with every shape of ending."""
    clock = ManualClock()
    controller, submit = build(clock, 5.0 if how == "grace" else None)
    heard: list[str] = []
    first = controller.subscribe(lambda event: heard.append(type(event).__name__))
    first()
    second = controller.subscribe(lambda event: heard.append(type(event).__name__))
    payloads = [Payload() for _ in range(8)]
    refs: list[weakref.ref[object]] = [weakref.ref(controller)]
    refs.extend(weakref.ref(payload) for payload in payloads)
    gate = asyncio.Event()
    done = asyncio.Event()
    done.set()

    async def job(payload: Payload, fail: bool, wait: asyncio.Event) -> Payload:
        await wait.wait()
        if fail:
            raise ValueError("job failed")
        return payload

    calls = [
        asyncio.create_task(submit(job, payloads[0], False, done)),
        asyncio.create_task(submit(job, payloads[1], True, done)),
        asyncio.create_task(capture(submit(job, payloads[2], True, done))),
    ]
    await clock.advance(2)
    # These block, so that what follows queues behind them.
    calls += [asyncio.create_task(submit(job, payloads[i], False, gate)) for i in (3, 4, 5)]
    calls.append(asyncio.create_task(submit(job, payloads[6], False, gate, deadline=0.5)))
    calls.append(asyncio.create_task(submit(job, payloads[7], True, gate)))
    await settle()
    calls[4].cancel()  # running or queued
    calls[7].cancel()
    await clock.advance(1)

    if how in ("drain", "abandoned-aclose"):
        closing = asyncio.create_task(controller.aclose())
        await settle()
        if how == "abandoned-aclose":
            closing.cancel()  # the caller stops waiting; the shutdown goes on
            await settle()
            closing = asyncio.create_task(controller.aclose())
        await _drain_out(closing, gate, clock)
    elif how == "cancel-pending":
        closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
        await _drain_out(closing, gate, clock)
    else:
        closing = asyncio.create_task(controller.aclose())
        await settle()
        if how == "escalate":
            await controller.aclose(mode="cancel-pending")
        for _ in range(100):
            if closing.done():
                break
            await clock.advance(1)
        await closing
    await asyncio.gather(*calls, return_exceptions=True)
    second()
    calls.clear()
    await assert_quiet(clock)
    return refs


@pytest.mark.parametrize("how", CLOSES)
@pytest.mark.parametrize("kind", sorted(BUILDERS))
async def test_a_closed_controller_and_its_job_arguments_are_collectable(
    kind: str, how: Close
) -> None:
    refs: list[weakref.ref[object]] = []
    for _ in range(2):
        refs += await _one_life(BUILDERS[kind], how)

    assert alive(refs) == []


@pytest.mark.parametrize("kind", sorted(BUILDERS))
async def test_many_lives_leave_no_more_objects_than_one(kind: str) -> None:
    for how in CLOSES:
        await _one_life(BUILDERS[kind], how)
    before = census()

    for _ in range(CYCLES):
        for how in CLOSES:
            await _one_life(BUILDERS[kind], how)

    assert grown(before, census()) == {}


async def test_a_provider_that_outlives_many_controllers_keeps_none_of_them() -> None:
    clock = ManualClock()
    provider = InMemorySynchronization(clock=clock)
    refs: list[weakref.ref[object]] = []

    async def job() -> None:
        return None

    for number in range(100):
        controller = RateController(1, synchronization=provider.scope("one"), clock=clock)
        other = GroupedRateController(
            groups={"a": Group(concurrency=1, max_queued=2)},
            synchronization=provider.scope(f"tenant-{number}"),
            clock=clock,
        )
        await controller.run(job)
        await other.run(job, group="a")
        await controller.aclose()
        await other.aclose()
        refs += [weakref.ref(controller), weakref.ref(other)]
        del controller, other

    await assert_quiet(clock)
    assert alive(refs) == []
    assert provider.snapshot().scopes == ()
    await provider.aclose()


async def test_a_controller_dropped_unused_or_idle_is_collectable_without_closing() -> None:
    async def job() -> None:
        return None

    async def use(kind: str) -> "weakref.ref[object]":
        clock = ManualClock()
        controller, submit = BUILDERS[kind](clock, None)
        await submit(job)
        await clock.advance(100)  # whatever it samples or evicts ends by itself
        await assert_quiet(clock)
        return weakref.ref(controller)

    # The shared ones keep a watcher while a scope is held (a listed finding).
    refs = [await use(kind) for kind in sorted(BUILDERS) if "shared" not in kind]
    await settle()
    gc.collect()

    assert alive(refs) == []


async def test_listeners_that_unsubscribe_and_resubscribe_do_not_pile_up() -> None:
    controller = RateController(1, clock=ManualClock())
    live: list[Callable[[], None]] = []
    heard = 0

    def listener(event: object) -> None:
        nonlocal heard
        heard += 1
        live.pop()()
        live.append(controller.subscribe(listener))

    live.append(controller.subscribe(listener))

    async def job() -> None:
        return None

    for _ in range(200):
        await controller.run(job)

    hub = controller._hub
    assert heard == 400  # started and finished, once each
    assert len(hub._listeners) == 1
    assert len(hub._pending) == 0
    await controller.aclose()
