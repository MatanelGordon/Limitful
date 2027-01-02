"""A listener that acts on a controller while its shutdown is announced: state, then jobs.

Only `asyncio.eager_task_factory` (3.12+) lets one: a listener is a plain
function, so a coroutine it starts runs inside it only there.
"""

import asyncio
import functools
from collections.abc import AsyncIterator, Callable, Coroutine
from typing import Any

import pytest
import pytest_asyncio

from limitful import (
    AsyncAccumulator,
    ControllerClosedError,
    DynamicGroupController,
    Group,
    GroupConfig,
    GroupedRateController,
    JobCancelledError,
    JobFinished,
    JobRejected,
    LimitfulEvent,
    LimitfulWarning,
    ManualQuota,
    RateController,
    SlidingWindow,
    StateChanged,
    ThroughputController,
    Wait,
)
from limitful._resource import CloseMode
from limitful.testing import ManualClock, settle


@pytest_asyncio.fixture(autouse=True)
async def eager() -> AsyncIterator[None]:
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("asyncio.eager_task_factory needs Python 3.12")
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    loop.set_task_factory(factory)
    try:
        yield
    finally:
        loop.set_task_factory(previous)


Controller = (
    RateController
    | ThroughputController
    | GroupedRateController
    | DynamicGroupController
    | AsyncAccumulator[str, str]
)
Call = Callable[[str, str], Coroutine[Any, Any, str]]


class Work:
    """Jobs held at one gate; each records the state of the controller it began in."""

    def __init__(self) -> None:
        self.gate = asyncio.Event()
        self.ran: list[str] = []

    async def job(self, name: str) -> str:
        self.ran.append(name)
        await self.gate.wait()
        return name


def once_on(
    controller: Controller,
    wanted: Callable[[LimitfulEvent], bool],
    act: Callable[[], Coroutine[Any, Any, object]],
) -> "list[asyncio.Task[object]]":
    """Start `act()` from inside the delivery of the first event that `wanted` accepts."""
    started: list[asyncio.Task[object]] = []
    starting = False

    def listen(event: LimitfulEvent) -> None:
        nonlocal starting
        if wanted(event) and not starting:
            starting = True
            started.append(asyncio.ensure_future(act()))

    controller.subscribe(listen)
    return started


def rejected(event: LimitfulEvent) -> bool:
    return isinstance(event, JobRejected)


def cancelled(event: LimitfulEvent) -> bool:
    return isinstance(event, JobFinished) and event.outcome == "cancelled"


async def close_and_collect(
    controller: Controller,
    work: Work,
    calls: "list[asyncio.Task[str]]",
    closing: "asyncio.Task[None]",
    acted: "list[asyncio.Task[object]]",
) -> dict[str, object]:
    """Let the running jobs end and return what each caller heard, by name."""
    await settle()
    work.gate.set()
    await settle()
    assert closing.done(), "aclose did not return"
    closing.result()
    assert all(task.done() for task in acted)
    for task in acted:
        task.result()
    assert all(call.done() for call in calls), "a caller was never answered"
    return {
        call.get_name(): call.exception() if call.exception() else call.result() for call in calls
    }


def state_is(current: str) -> Callable[[LimitfulEvent], bool]:
    return lambda event: isinstance(event, StateChanged) and event.current == current


def spawn(call: Call, names: str, group: str = "a") -> "list[asyncio.Task[str]]":
    return [asyncio.create_task(call(name, group), name=name) for name in names]


def kinds(results: dict[str, object]) -> dict[str, object]:
    return {name: type(value) for name, value in results.items()}


# HC-4


async def test_escalating_from_a_rejection_listener_turns_every_waiting_caller_away() -> None:
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=2))
    work = Work()
    calls = spawn(lambda name, _: controller.run(work.job, name), "ABCD")
    await settle()  # A runs, B is queued, C and D wait outside the queue
    acted = once_on(controller, rejected, lambda: controller.aclose(mode="cancel-pending"))

    closing = asyncio.create_task(controller.aclose())
    results = await close_and_collect(controller, work, calls, closing, acted)

    assert work.ran == ["A"]
    assert kinds(results) == {
        "A": JobCancelledError,  # running, and no grace period holds the cancel
        "B": JobCancelledError,
        "C": ControllerClosedError,
        "D": ControllerClosedError,
    }
    assert controller.snapshot().state == "closed"
    totals = controller.snapshot().totals
    assert (totals.accepted, totals.succeeded, totals.cancelled, totals.rejected) == (2, 0, 2, 2)


def grouped() -> tuple[Controller, Call, Work]:
    group = Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=2))
    controller = GroupedRateController(groups={"a": group, "b": group})
    work = Work()
    return controller, lambda name, key: controller.run(work.job, name, group=key), work


def dynamic() -> tuple[Controller, Call, Work]:
    config = GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=2))
    controller = DynamicGroupController(
        configure_group=lambda _: config, idle_time_to_live=10.0, max_active_groups=2
    )
    work = Work()
    return controller, lambda name, key: controller.run(work.job, name, group=key), work


@pytest.mark.parametrize("build", [grouped, dynamic])
async def test_escalating_during_close_starts_nothing_in_any_group(
    build: Callable[[], tuple[Controller, Call, Work]],
) -> None:
    controller, call, work = build()
    calls = spawn(call, "ABCD", "a") + spawn(call, "EFGH", "b")
    await settle()
    acted = once_on(controller, rejected, lambda: controller.aclose(mode="cancel-pending"))

    closing = asyncio.create_task(controller.aclose())
    results = await close_and_collect(controller, work, calls, closing, acted)

    assert work.ran == ["A", "E"]
    assert kinds(results) == {
        "A": JobCancelledError,
        "B": JobCancelledError,
        "C": ControllerClosedError,
        "D": ControllerClosedError,
        "E": JobCancelledError,
        "F": JobCancelledError,
        "G": ControllerClosedError,
        "H": ControllerClosedError,
    }


# HC-5


async def test_a_config_change_from_a_listener_during_cancel_pending_starts_nothing() -> None:
    clock = ManualClock()
    controller = ThroughputController(3, 10.0, strategy=SlidingWindow(), clock=clock)
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    await controller.run(job, "A", cost=2)  # one credit left
    first = asyncio.create_task(controller.run(job, "B", cost=2))  # does not fit: queued
    second = asyncio.create_task(controller.run(job, "C", cost=1))  # fits, behind B
    await settle()
    acted: list[asyncio.Future[int]] = []

    def change(event: LimitfulEvent) -> None:
        if cancelled(event) and not acted:
            acted.append(asyncio.ensure_future(controller.update(max_queued=10)))

    controller.subscribe(change)

    await controller.aclose(mode="cancel-pending")
    await settle()

    assert ran == ["A"]
    assert [type(call.exception()) for call in (first, second)] == [JobCancelledError] * 2
    assert acted and acted[0].done()
    assert controller.snapshot().totals.cancelled == 2


async def test_a_config_change_during_a_drain_admits_no_waiting_caller() -> None:
    controller = ThroughputController(
        1,
        10.0,
        strategy=SlidingWindow(),
        max_queued=1,
        overflow=Wait(max_waiting=2),
        clock=ManualClock(),
    )
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    await controller.run(job, "A")
    calls = spawn(lambda name, _: controller.run(job, name), "BCD")
    await settle()  # B is queued behind the limit, C and D wait outside the queue
    acted = once_on(controller, rejected, lambda: controller.update(max_queued=10))

    closing = asyncio.create_task(controller.aclose())
    await settle()
    snapshot = controller.snapshot()
    assert (snapshot.queued, snapshot.waiting_for_queue) == (1, 0)
    assert acted and acted[0].done()
    assert [type(call.exception()) for call in calls[1:]] == [ControllerClosedError] * 2

    await controller.aclose(mode="cancel-pending")
    await closing
    assert ran == ["A"]


# The accumulator records its events and delivers them after the change, so a
# listener finds nothing half done. These hold that.


@pytest.mark.parametrize("wanted", [rejected, cancelled])
async def test_an_accumulator_listener_may_escalate_during_close(
    wanted: Callable[[LimitfulEvent], bool],
) -> None:
    work = Work()

    async def upper(items: "list[str]") -> "list[str | Exception]":
        await work.job("".join(items))
        return [*items]

    controller: AsyncAccumulator[str, str] = AsyncAccumulator(
        upper,  # type: ignore[arg-type]  # a list is a Sequence
        max_batch_size=1,
        accumulation_interval=1.0,
        max_queued=1,
        overflow=Wait(max_waiting=2),
        clock=ManualClock(),
    )
    calls = spawn(lambda name, _: controller.submit(name), "ABCD")
    await settle()  # A runs, B is queued, C and D wait outside the queue
    acted = once_on(controller, wanted, lambda: controller.aclose(mode="cancel-pending"))

    mode = "drain" if wanted is rejected else "cancel-pending"
    closing = asyncio.create_task(controller.aclose(mode=mode))  # type: ignore[arg-type]
    await settle()
    work.gate.set()
    await settle()

    assert closing.done()
    closing.result()
    assert acted and acted[0].done()
    acted[0].result()
    assert all(call.done() for call in calls)
    assert work.ran == ["A"]
    assert controller.snapshot().totals.rejected == 2


# T1: the same, while a drain escalates. Only `_escalate_close`'s own hold covers it.


async def test_a_config_change_from_a_listener_while_a_drain_escalates_starts_nothing() -> None:
    controller = ThroughputController(3, 10.0, strategy=SlidingWindow(), clock=ManualClock())
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    await controller.run(job, "A", cost=2)
    first = asyncio.create_task(controller.run(job, "B", cost=2))
    second = asyncio.create_task(controller.run(job, "C", cost=1))
    await settle()
    drain = asyncio.create_task(controller.aclose())
    await settle()
    acted = once_on(controller, cancelled, lambda: controller.update(max_queued=10))

    await controller.aclose(mode="cancel-pending")
    await drain
    await settle()

    assert acted and acted[0].done()
    assert ran == ["A"]
    assert [type(call.exception()) for call in (first, second)] == [JobCancelledError] * 2


# R1: `StateChanged` comes before the shutdown hook, so its listeners act on full queues.


def one_credit(**options: Any) -> ThroughputController:
    return ThroughputController(
        100,
        10.0,
        strategy=SlidingWindow(),
        quota=ManualQuota(capacity=10, initial_credits=1),
        clock=ManualClock(),
        **options,
    )


@pytest.mark.parametrize("work", ["run", "slot"])
@pytest.mark.parametrize("draining_first", [False, True])
@pytest.mark.parametrize("grace", [None, 30.0])
async def test_quota_added_on_cancelling_starts_no_queued_work(
    grace: float | None, draining_first: bool, work: str
) -> None:
    controller = one_credit(graceful_shutdown_period=grace)
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    async def block(name: str) -> str:
        async with controller.slot():
            return await job(name)

    use = block if work == "slot" else lambda name: controller.run(job, name)
    await use("A")  # the whole quota
    queued = asyncio.create_task(use("B"))
    await settle()
    drain = asyncio.create_task(controller.aclose()) if draining_first else None
    await settle()
    acted = once_on(controller, state_is("cancelling"), lambda: controller.adjust_quota(5))

    await controller.aclose(mode="cancel-pending")
    if drain is not None:
        await drain
    await settle()

    assert acted and acted[0].done()
    assert ran == ["A"]
    assert type(queued.exception()) is JobCancelledError


async def test_a_config_change_on_draining_admits_no_waiting_caller() -> None:
    controller = ThroughputController(
        1,
        10.0,
        strategy=SlidingWindow(),
        max_queued=1,
        overflow=Wait(max_waiting=2),
        clock=ManualClock(),
    )

    async def job(name: str) -> str:
        return name

    await controller.run(job, "A")
    calls = spawn(lambda name, _: controller.run(job, name), "BCD")
    await settle()  # B is queued, C and D wait outside the queue
    acted = once_on(controller, state_is("draining"), lambda: controller.update(max_queued=10))

    closing = asyncio.create_task(controller.aclose())
    await settle()

    assert acted and acted[0].done()
    assert (controller.snapshot().queued, controller.snapshot().waiting_for_queue) == (1, 0)
    assert [type(call.exception()) for call in calls[1:]] == [ControllerClosedError] * 2
    await controller.aclose(mode="cancel-pending")
    await closing


async def test_quota_added_on_draining_still_starts_the_queued_job() -> None:
    # What the listener asked for is held back, not lost: the drain runs it.
    controller = one_credit()
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    await controller.run(job, "A")
    queued = asyncio.create_task(controller.run(job, "B"))
    await settle()
    once_on(controller, state_is("draining"), lambda: controller.adjust_quota(5))

    closing = asyncio.create_task(controller.aclose())
    await settle()

    assert closing.done() and queued.done()
    assert (ran, queued.result()) == (["A", "B"], "B")


# R2: a submission from that listener is refused, as after it.


def submitter(kind: str) -> tuple[Controller, Callable[[str], Coroutine[Any, Any, str]], list[str]]:
    ran: list[str] = []

    async def job(name: str) -> str:
        ran.append(name)
        return name

    async def in_slot(controller: "RateController | ThroughputController", name: str) -> str:
        async with controller.slot():
            return await job(name)

    if kind.startswith("rate"):
        rate = RateController(5, graceful_shutdown_period=30.0)
        if kind == "rate-slot":
            return rate, functools.partial(in_slot, rate), ran
        return rate, lambda name: rate.run(job, name), ran
    if kind.startswith("throughput"):
        throughput = ThroughputController(
            5, 10.0, strategy=SlidingWindow(), graceful_shutdown_period=30.0, clock=ManualClock()
        )
        if kind == "throughput-slot":
            return throughput, functools.partial(in_slot, throughput), ran
        return throughput, lambda name: throughput.run(job, name), ran
    if kind == "grouped":
        grouped_one = GroupedRateController(
            groups={"a": Group(concurrency=5)}, graceful_shutdown_period=30.0
        )
        return grouped_one, lambda name: grouped_one.run(job, name, group="a"), ran
    dynamic_one = DynamicGroupController(
        configure_group=lambda _: GroupConfig.rate(5, max_queued=5),
        idle_time_to_live=10.0,
        max_active_groups=2,
        graceful_shutdown_period=30.0,
    )
    return dynamic_one, lambda name: dynamic_one.run(job, name, group="a"), ran


@pytest.mark.parametrize(
    ("mode", "state"), [("drain", "draining"), ("cancel-pending", "cancelling")]
)
@pytest.mark.parametrize(
    "kind", ["rate", "rate-slot", "throughput", "throughput-slot", "grouped", "dynamic"]
)
async def test_a_submission_from_a_state_listener_is_refused(
    kind: str, mode: CloseMode, state: str
) -> None:
    controller, submit, ran = submitter(kind)
    refusals: list[str] = []

    def record(event: LimitfulEvent) -> None:
        if isinstance(event, JobRejected):
            refusals.append(event.reason)

    controller.subscribe(record)
    acted = once_on(controller, state_is(state), lambda: submit("late"))

    await controller.aclose(mode=mode)
    await settle()

    assert ran == []
    assert type(acted[0].exception()) is ControllerClosedError
    assert refusals == ["controller-closed"]


async def test_a_shared_call_from_a_state_listener_does_not_attach() -> None:
    controller = RateController(1)
    gate = asyncio.Event()

    async def job(name: str) -> str:
        await gate.wait()
        return name

    shared = controller.wrap(job, share_job_by=lambda name: name)
    running = asyncio.create_task(shared("A"))
    await settle()
    acted = once_on(controller, state_is("draining"), lambda: shared("A"))

    closing = asyncio.create_task(controller.aclose())
    await settle()
    gate.set()
    await closing

    assert await running == "A"
    assert type(acted[0].exception()) is ControllerClosedError


# R1 in the accumulator: `flush` launches a batch, which makes room in the queue.


async def test_a_flush_on_draining_admits_no_waiting_caller() -> None:
    work = Work()
    work.gate.set()

    async def upper(items: "list[str]") -> "list[str | Exception]":
        await work.job("".join(items))
        return [*items]

    # Only a queue smaller than a batch can be full while a batch slot is free.
    with pytest.warns(LimitfulWarning, match="can never fill"):
        controller: AsyncAccumulator[str, str] = AsyncAccumulator(
            upper,  # type: ignore[arg-type]  # a list is a Sequence
            max_batch_size=5,
            accumulation_interval=1.0,
            max_queued=2,
            overflow=Wait(max_waiting=2),
            clock=ManualClock(),
        )
    calls = spawn(lambda name, _: controller.submit(name), "ABCD")
    await settle()  # A and B wait for the window, C and D outside the queue
    acted = once_on(controller, state_is("draining"), controller.flush)

    await controller.aclose()
    await settle()

    assert acted and acted[0].done()
    acted[0].result()
    assert work.ran == ["AB"]
    assert [type(call.exception()) for call in calls[2:]] == [ControllerClosedError] * 2
