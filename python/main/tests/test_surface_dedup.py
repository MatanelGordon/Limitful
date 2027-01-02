"""`deduplicate_by`: a second submission of a key that is still queued is refused."""

import asyncio
from collections.abc import Hashable
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _surface_helpers import (
    TICKS,
    assert_nothing_left,
    close_within_one_settle,
    task_factory,  # noqa: F401
    ticks,
)

from limitful import (
    AlreadyQueuedError,
    ControllerClosedError,
    Err,
    JobCancelledError,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    QueueFullError,
    RateController,
    TimedOutError,
    Wait,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _by_name(name: str) -> Hashable:
    return name


# JO-029: a duplicate of queued work is rejected and never shares the original's result.
async def test_a_duplicate_of_a_queued_job_is_rejected(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock, name="billing")
    controller.subscribe(recorder)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    first = spawn(issue("r-9"))
    await settle()

    with pytest.raises(AlreadyQueuedError) as duplicate:
        await issue("r-9")

    error = duplicate.value
    assert (error.key, error.source, error.job_id) == ("r-9", "billing", None)
    rejected = recorder.of_type(JobRejected)
    assert [(event.reason, event.task_name) for event in rejected] == [("already-queued", "job")]
    assert controller.snapshot().totals.rejected == 1
    assert controller.snapshot().queued == 1
    bench.release("holder", "r-9")
    assert [await holder, await first] == ["holder", "r-9"]
    assert bench.started == ["holder", "r-9"]
    await assert_nothing_left(controller, clock)


# JO-029: D-184 defines queued work only; a started job no longer blocks its key.
async def test_a_started_job_does_not_block_its_key(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(2, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    first = spawn(issue("a"))
    await settle()

    second = spawn(issue("a"))
    await settle()

    assert bench.started == ["a", "a"]
    bench.release("a")
    await asyncio.gather(first, second)
    await assert_nothing_left(controller, clock)


# JO-030: the caller's key function decides, and the correlation id is not a key.
async def test_the_key_function_sees_the_arguments_and_ids_are_not_keys(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    seen: list[tuple[str, int]] = []
    gate = asyncio.Event()

    async def charge(account: str, *, cents: int) -> str:
        await gate.wait()
        return f"{account}:{cents}"

    def key(account: str, *, cents: int) -> Hashable:
        seen.append((account, cents))
        return f"{account}:{cents}"

    async def blocker() -> None:
        await gate.wait()

    wrapped = controller.wrap(charge, deduplicate_by=key)
    # An id that spells a key is still only an id.
    held = asyncio.create_task(controller.run(blocker, id="ana:1"))
    await settle()
    first = spawn(wrapped("ana", cents=1))
    second = spawn(wrapped("ana", cents=2))
    await settle()

    assert seen == [("ana", 1), ("ana", 2)]
    assert controller.snapshot().queued == 2
    assert len({event.job_id for event in recorder.of_type(JobQueued)}) == 2
    with pytest.raises(AlreadyQueuedError) as duplicate:
        await wrapped("ana", cents=2)
    assert duplicate.value.key == "ana:2"
    gate.set()
    await held
    assert [await first, await second] == ["ana:1", "ana:2"]
    await assert_nothing_left(controller, clock)


async def test_keys_are_separate_per_wrapper(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    invoices = controller.wrap(bench.job, deduplicate_by=_by_name)
    receipts = controller.wrap(bench.job, deduplicate_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    queued = [spawn(invoices("1")), spawn(receipts("1"))]
    await settle()

    assert controller.snapshot().queued == 2
    bench.release_all()
    await asyncio.gather(holder, *queued)


@pytest.mark.parametrize("how", ["timeout", "cancel", "shutdown", "start"])
async def test_the_key_is_free_once_the_job_stops_waiting(how: str) -> None:
    clock = ManualClock()
    bench = Bench()
    controller = RateController(1, queue_wait_timeout=5.0, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    first = spawn(issue("k"))
    await settle()

    if how == "timeout":
        await clock.advance(5.0)
        assert isinstance(first.exception(), TimedOutError)
    elif how == "cancel":
        first.cancel()
        await settle()
    elif how == "start":
        bench.release("holder")
        await settle()
        assert bench.started == ["holder", "k"]
    else:
        await controller.aclose(mode="cancel-pending")
    await settle()

    if how == "shutdown":
        # A closed controller says so, rather than blaming the duplicate.
        with pytest.raises(ControllerClosedError):
            await issue("k")
        assert isinstance(first.exception(), JobCancelledError)
        assert isinstance(holder.exception(), JobCancelledError)
        return
    again = spawn(issue("k"))
    await settle()
    assert not again.done()
    bench.release_all()
    await asyncio.gather(holder, first, again, return_exceptions=True)
    assert again.result() == "k"
    await assert_nothing_left(controller, clock)


async def test_a_submission_that_was_rejected_holds_no_key(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    others = [spawn(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()

    for _ in range(2):
        with pytest.raises(QueueFullError):
            await issue("k")

    bench.release("x", "y", "k")
    await asyncio.gather(*others)
    assert await issue("k") == "k"


async def test_a_job_waiting_to_enter_the_queue_holds_its_key(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=4), clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    others = [spawn(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    parked = spawn(issue("k"))
    await settle()
    assert controller.snapshot().waiting_for_queue == 1

    assert isinstance((await capture(issue("k"))), Err)
    with pytest.raises(AlreadyQueuedError):
        await issue("k")

    bench.release("x", "y", "k")
    await asyncio.gather(parked, *others)


async def test_a_listener_that_submits_the_same_key_when_the_job_queues_is_refused(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    await settle()
    duplicates: list[asyncio.Task[str]] = []

    def again(event: LimitfulEvent) -> None:
        if isinstance(event, JobQueued) and not duplicates:
            duplicates.append(spawn(issue("k")))

    controller.subscribe(again)
    first = spawn(issue("k"))
    await settle()

    assert isinstance(duplicates[0].exception(), AlreadyQueuedError)
    bench.release("holder", "k")
    await asyncio.gather(holder, first)


async def test_a_started_job_reports_no_duplicate_to_its_own_listener(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(2, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    follow_ups: list[asyncio.Task[str]] = []

    def again(event: LimitfulEvent) -> None:
        if isinstance(event, JobStarted) and not follow_ups:
            follow_ups.append(spawn(issue("k")))

    controller.subscribe(again)
    first = spawn(issue("k"))
    await settle()

    assert not follow_ups[0].done()
    bench.release("k")
    await asyncio.gather(first, *follow_ups)


async def test_a_key_function_that_raises_submits_nothing(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    failure = KeyError("no tenant")

    async def job(name: str) -> str:
        raise AssertionError("never runs")

    def broken(name: str) -> Hashable:
        raise failure

    with pytest.raises(KeyError) as raised:
        await controller.wrap(job, deduplicate_by=broken)("a")
    assert raised.value is failure
    with pytest.raises(TypeError, match="unhashable"):
        await controller.wrap(job, deduplicate_by=lambda name: [name])("a")  # type: ignore[arg-type, return-value]  # a list
    assert controller.snapshot().totals.accepted == 0
    assert controller.snapshot().totals.rejected == 0


async def test_a_key_function_that_returns_an_awaitable_is_refused() -> None:
    controller = RateController(1)

    async def job(name: str) -> str:
        return name

    async def async_key(name: str) -> str:
        return name

    # Every coroutine object is a distinct key, which would switch the option off unnoticed.
    with pytest.raises(TypeError, match="plain function"):
        controller.wrap(job, deduplicate_by=async_key)  # type: ignore[arg-type]  # async
    with pytest.raises(TypeError, match="plain function"):
        await controller.wrap(job, deduplicate_by=lambda name: async_key(name))("a")  # type: ignore[arg-type, return-value]  # async
    with pytest.raises(TypeError, match="function"):
        controller.wrap(job, deduplicate_by="name")  # type: ignore[call-overload]  # not callable


def test_a_decorator_factory_takes_no_key_function() -> None:
    controller = RateController(1)
    keyed: dict[str, Any] = {"deduplicate_by": _by_name}

    with pytest.raises(TypeError, match="needs the function"):
        controller.wrap(**keyed)


# JO-035: a wrapper has one duplicate policy.
def test_both_duplicate_policies_are_a_configuration_error() -> None:
    controller = RateController(1)

    async def job(name: str) -> str:
        return name

    both: dict[str, Any] = {"deduplicate_by": _by_name, "share_job_by": _by_name}
    with pytest.raises(ValueError, match="cannot be combined"):
        controller.wrap(job, **both)


@pytest.mark.parametrize("delay", TICKS)
@pytest.mark.usefixtures("task_factory")
async def test_cancelling_at_any_tick_leaves_no_key_behind(delay: int) -> None:
    clock = ManualClock()
    controller = RateController(1, clock=clock)

    async def job(name: str) -> str:
        await ticks(3)
        return name

    issue = controller.wrap(job, deduplicate_by=_by_name)
    holder = spawn(controller.run(job, "holder"))
    queued = spawn(issue("k"))
    await ticks(delay)
    queued.cancel()
    await settle()

    assert await holder == "holder"
    assert await issue("k") == "k"
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


async def test_a_closing_controller_says_closed_and_the_queued_job_keeps_its_key(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    issue = controller.wrap(bench.job, deduplicate_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    queued = spawn(issue("k"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()

    for _ in range(2):
        with pytest.raises(ControllerClosedError):
            await issue("k")

    bench.release("holder", "k")
    assert [await holder, await queued] == ["holder", "k"]
    await closing


async def test_any_awaitable_returned_as_a_key_is_refused() -> None:
    controller = RateController(1)
    pending: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def job(name: str) -> str:
        return name

    with pytest.raises(TypeError, match="plain function"):
        await controller.wrap(job, share_job_by=lambda name: pending)("a")
    pending.cancel()
