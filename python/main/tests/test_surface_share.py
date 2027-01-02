"""`share_job_by`: concurrent calls with one key share one job (D-244, D-251, D-252)."""

import asyncio
import itertools
from collections.abc import Awaitable, Callable, Hashable
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _surface_helpers import (
    TICKS,
    assert_nothing_left,
    close_within_one_settle,
    task_factory,  # noqa: F401
    ticks,
)

from limitful import (
    CallCoalesced,
    ControllerClosedError,
    Err,
    JobCancelledError,
    JobFinished,
    JobInfo,
    JobQueued,
    JobStarted,
    Ok,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    Wait,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _by_name(name: str) -> Hashable:
    return name


# JO-031: one queue entry, one slot, one execution, one set of job events.
# JO-036: each attachment emits exactly one CallCoalesced with the shared job's id.
@pytest.mark.parametrize("queued", [False, True], ids=["running", "queued"])
async def test_calls_with_one_key_share_one_job(
    queued: bool, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock, name="settings")
    controller.subscribe(recorder)
    load = controller.wrap(bench.job, name="load", share_job_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder")) if queued else None
    await settle()
    callers = [spawn(load("acme")) for _ in range(5)]
    await settle()

    snapshot = controller.snapshot()
    assert (snapshot.in_flight, snapshot.queued) == (1, 1 if queued else 0)
    announced = recorder.of_type(JobQueued) if queued else recorder.of_type(JobStarted)
    (job_id,) = [event.job_id for event in announced if event.task_name == "load"]
    attached = recorder.of_type(CallCoalesced)
    assert [(e.job_id, e.source, e.task_name, e.group) for e in attached] == [
        (job_id, "settings", "load", None)
    ] * 4
    bench.release_all()
    assert await asyncio.gather(*callers) == ["acme"] * 5
    if holder is not None:
        await holder
    assert bench.started.count("acme") == 1
    assert [e.task_name for e in recorder.of_type(JobStarted)].count("load") == 1
    assert [e.task_name for e in recorder.of_type(JobFinished)].count("load") == 1
    assert len(recorder.of_type(JobQueued)) == (1 if queued else 0)
    assert controller.snapshot().totals.accepted == (2 if queued else 1)
    await assert_nothing_left(controller, clock)


# JO-032: every attached caller receives the same value.
async def test_every_caller_gets_the_same_object(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    gate = asyncio.Event()

    async def load(name: str) -> dict[str, str]:
        await gate.wait()
        return {"tenant": name}

    wrapped = controller.wrap(load, share_job_by=_by_name)
    callers = [asyncio.create_task(wrapped("a")) for _ in range(3)]
    await settle()
    gate.set()
    first, second, third = await asyncio.gather(*callers)

    assert first is second is third
    await assert_nothing_left(controller, clock)


# JO-032: a task failure is shared, and each caller sees it as a job failure of that job.
async def test_every_caller_gets_the_same_task_failure(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock, name="shared")
    controller.subscribe(recorder)
    gate = asyncio.Event()
    failure = ValueError("down")

    async def load(name: str) -> str:
        await gate.wait()
        raise failure

    wrapped = controller.wrap(load, share_job_by=_by_name)
    plain = [asyncio.create_task(wrapped("a")) for _ in range(2)]
    captured = [asyncio.create_task(capture(wrapped("a"))) for _ in range(2)]
    await settle()
    gate.set()
    raised = await asyncio.gather(*plain, return_exceptions=True)
    outcomes = await asyncio.gather(*captured)

    assert raised == [failure, failure]
    job_id = finished(recorder.events)[0].job_id
    for outcome in outcomes:
        assert isinstance(outcome, Err)
        assert isinstance(outcome.error, TaskFailedError)
        assert outcome.error.cause is failure
        assert (outcome.error.source, outcome.error.job_id) == ("shared", job_id)
    await assert_nothing_left(controller, clock)


# JO-032: a library outcome is shared too, as a new instance for each caller.
async def test_every_caller_gets_its_own_copy_of_a_queue_wait_timeout(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, queue_wait_timeout=5.0, clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder"))
    callers = [spawn(load("a")) for _ in range(3)]
    await clock.advance(5.0)

    errors = [caller.exception() for caller in callers]
    assert all(isinstance(e, TimedOutError) and e.stage == "queue-wait" for e in errors)
    assert len({id(error) for error in errors}) == 3
    assert len({error.job_id for error in errors if isinstance(error, TimedOutError)}) == 1
    bench.release("holder")
    await holder
    await assert_nothing_left(controller, clock)


# JO-032: shutdown is one of the shared outcomes.
@pytest.mark.parametrize("running", [True, False], ids=["executing", "queued"])
async def test_every_caller_hears_that_shutdown_cancelled_the_job(
    running: bool, clock: ManualClock
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    holder = None if running else spawn(controller.run(bench.job, "holder"))
    await settle()
    callers = [asyncio.create_task(capture(load("a"))) for _ in range(2)]
    await settle()

    await controller.aclose(mode="cancel-pending")
    first, second = await asyncio.gather(*callers)

    assert isinstance(first, Err) and isinstance(second, Err)
    for outcome in (first, second):
        assert isinstance(outcome.error, JobCancelledError)
        assert outcome.error.stage == ("executing" if running else "queued")
    assert first.error is not second.error
    if holder is not None:
        assert isinstance(holder.exception(), JobCancelledError)


# JO-033: nothing is cached once the outcome has been delivered.
@pytest.mark.parametrize("fails", [False, True], ids=["value", "failure"])
async def test_a_call_after_delivery_starts_a_new_job(fails: bool, clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)
    runs: list[str] = []

    async def load(name: str) -> int:
        runs.append(name)
        if fails:
            raise ValueError(name)
        return len(runs)

    wrapped = controller.wrap(load, share_job_by=_by_name)
    first = await capture(wrapped("a"))
    second = await capture(wrapped("a"))

    assert runs == ["a", "a"]
    assert first != second
    await assert_nothing_left(controller, clock)


async def test_keys_are_per_wrapper_and_per_key(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(8, clock=clock)
    first = controller.wrap(bench.job, share_job_by=_by_name)
    second = controller.wrap(bench.job, share_job_by=_by_name)
    callers = [spawn(first("a")), spawn(second("a")), spawn(first("b"))]
    await settle()

    assert controller.snapshot().in_flight == 3
    bench.release_all()
    await asyncio.gather(*callers)


# JO-034 (as amended by D-248): a caller's cancellation detaches that caller only; the
# shared job is cancelled when the last one leaves, queued or running.
@pytest.mark.parametrize("order", list(itertools.permutations(range(3))), ids=str)
@pytest.mark.parametrize("queued", [False, True], ids=["running", "queued"])
async def test_the_job_is_cancelled_only_when_the_last_caller_leaves(
    queued: bool, order: tuple[int, ...]
) -> None:
    clock = ManualClock()
    bench = Bench()
    recorder = EventRecorder()
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    load = controller.wrap(bench.job, name="load", share_job_by=_by_name)
    holder = spawn(controller.run(bench.job, "holder")) if queued else None
    await settle()
    callers = [spawn(load("a")) for _ in range(3)]
    await settle()

    for index in order[:2]:
        callers[index].cancel()
        await settle()
        assert callers[index].cancelled()
    assert bench.cancelled == []
    assert [e for e in recorder.of_type(JobFinished) if e.task_name == "load"] == []
    snapshot = controller.snapshot()
    assert (snapshot.queued, snapshot.in_flight) == ((1, 1) if queued else (0, 1))

    callers[order[2]].cancel()
    await settle()

    assert callers[order[2]].cancelled()
    ended = [e for e in recorder.of_type(JobFinished) if e.task_name == "load"]
    assert [e.outcome for e in ended] == ["cancelled"]
    assert bench.cancelled == ([] if queued else ["a"])
    if holder is not None:
        assert controller.snapshot().queued == 0
        bench.release("holder")
        await holder
    assert bench.started == (["holder"] if queued else ["a"])
    await assert_nothing_left(controller, clock)


async def test_callers_who_stay_get_the_result_after_others_left(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    first, second, third = (spawn(load("a")) for _ in range(3))
    await settle()

    first.cancel()  # the caller that submitted the job
    await settle()
    late = spawn(load("a"))
    await settle()
    bench.release("a")

    assert [await second, await third, await late] == ["a"] * 3
    assert bench.started == ["a"]
    await assert_nothing_left(controller, clock)


async def test_a_call_after_everyone_left_starts_a_new_job_while_the_old_one_unwinds(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(2, clock=clock)
    load = controller.wrap(bench.stubborn, share_job_by=_by_name)
    first = spawn(load("a"))
    await settle()
    first.cancel()
    await settle()
    assert controller.snapshot().in_flight == 1

    second = spawn(load("a"))
    await settle()

    assert bench.started == ["a", "a"]
    assert controller.snapshot().in_flight == 2
    bench.release("a")  # the old job finishes unwinding and must not forget the new one
    await settle()
    third = spawn(load("a"))
    await settle()
    assert controller.snapshot().in_flight == 1
    assert bench.started == ["a", "a"]
    second.cancel()
    await settle()
    third.cancel()
    await settle()
    await assert_nothing_left(controller, clock)


async def test_a_job_that_timed_out_and_is_still_unwinding_is_not_joined(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(2, execution_timeout=1.0, clock=clock)
    load = controller.wrap(bench.stubborn, share_job_by=_by_name)
    first = spawn(load("a"))
    await clock.advance(1.0)
    assert isinstance(first.exception(), TimedOutError)

    second = spawn(load("a"))
    await settle()

    assert bench.started == ["a", "a"]
    bench.release("a")
    await clock.advance(1.0)
    assert isinstance(second.exception(), TimedOutError)
    await assert_nothing_left(controller, clock)


async def test_a_rejected_first_call_leaves_nothing_to_join(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    others = [spawn(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()

    for _ in range(2):
        with pytest.raises(QueueFullError):
            await load("a")

    bench.release("x", "y", "a")
    await asyncio.gather(*others)
    assert await load("a") == "a"
    await assert_nothing_left(controller, clock)


async def test_callers_join_a_job_that_is_waiting_to_enter_the_queue(clock: ManualClock) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    others = [spawn(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    callers = [spawn(load("a")) for _ in range(3)]
    await settle()

    assert controller.snapshot().waiting_for_queue == 1
    assert controller.snapshot().totals.rejected == 0
    bench.release("x", "y", "a")
    assert await asyncio.gather(*callers) == ["a"] * 3
    await asyncio.gather(*others)
    await assert_nothing_left(controller, clock)


async def test_a_closing_controller_refuses_a_call_instead_of_attaching_it(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    first = spawn(load("a"))
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()

    with pytest.raises(ControllerClosedError):
        await load("a")

    assert recorder.of_type(CallCoalesced) == []
    bench.release("a")
    assert await first == "a"
    await closing


async def test_the_shared_function_sees_the_shared_job(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock, name="who")

    async def who(name: str) -> JobInfo | None:
        await asyncio.sleep(0)
        return current_job()

    wrapped = controller.wrap(who, share_job_by=_by_name)
    first, second = await asyncio.gather(wrapped("a"), wrapped("a"))

    assert first is not None and first == second
    assert (first.controller, first.task_name) == ("who", "who")


async def test_a_key_function_gets_the_calls_arguments(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)
    gate = asyncio.Event()
    runs: list[tuple[str, bool]] = []

    async def load(name: str, *, fresh: bool = False) -> str:
        runs.append((name, fresh))
        await gate.wait()
        return name

    wrapped = controller.wrap(load, share_job_by=lambda name, *, fresh=False: (name, fresh))
    callers = [
        asyncio.create_task(wrapped("a")),
        asyncio.create_task(wrapped("a", fresh=True)),
        asyncio.create_task(wrapped("a", fresh=True)),
    ]
    await settle()
    gate.set()
    await asyncio.gather(*callers)

    assert runs == [("a", False), ("a", True)]


# JO-037 (as amended by D-252): a wrapped call takes no job options in Python, so a
# keyword that spells one belongs to the function and is never applied to the job.
async def test_a_wrapped_call_takes_no_job_options(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    received: list[object] = []

    async def load(name: str, **extra: object) -> str:
        received.append(extra)
        return name

    wrapped = controller.wrap(load, share_job_by=lambda name, **extra: name)

    assert await wrapped("a", priority=9, id="mine") == "a"
    assert received == [{"priority": 9, "id": "mine"}]
    assert finished(recorder.events)[0].job_id != "mine"


async def test_capture_of_a_shared_value(clock: ManualClock) -> None:
    controller = RateController(1, clock=clock)

    async def load(name: str) -> str:
        await asyncio.sleep(0)
        return name

    wrapped = controller.wrap(load, share_job_by=_by_name)

    outcomes = await asyncio.gather(capture(wrapped("a")), capture(wrapped("a")))

    assert list(outcomes) == [Ok("a")] * 2


@pytest.mark.parametrize("leaving", [(0,), (1,), (0, 1)], ids=["first", "second", "both"])
@pytest.mark.parametrize("delay", TICKS)
@pytest.mark.usefixtures("task_factory")
async def test_cancelling_callers_at_any_tick_leaks_nothing(
    delay: int, leaving: tuple[int, ...]
) -> None:
    clock = ManualClock()
    controller = RateController(1, execution_timeout=60.0, clock=clock)

    async def load(name: str) -> str:
        await ticks(3)
        return name

    wrapped = controller.wrap(load, share_job_by=_by_name)
    holder = spawn(controller.run(load, "holder"))
    callers = [spawn(wrapped("a")), spawn(wrapped("a"))]
    await ticks(delay)
    for index in leaving:
        callers[index].cancel()
    await settle()

    assert await holder == "holder"
    for index, caller in enumerate(callers):
        assert caller.done()
        if not caller.cancelled():
            assert caller.result() == "a"
        else:
            assert index in leaving
    assert await wrapped("a") == "a"
    await assert_nothing_left(controller, clock)
    await close_within_one_settle(controller)


@pytest.mark.usefixtures("task_factory")
async def test_callers_who_all_leave_the_waiting_room_take_the_shared_job_with_them(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = RateController(1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock)
    load = controller.wrap(bench.job, share_job_by=_by_name)
    others = [spawn(controller.run(bench.job, name)) for name in ("x", "y")]
    await settle()
    callers = [spawn(load("a")) for _ in range(2)]
    await settle()

    callers[0].cancel()
    await settle()
    assert controller.snapshot().waiting_for_queue == 1
    callers[1].cancel()
    await settle()

    assert all(caller.cancelled() for caller in callers)
    assert controller.snapshot().waiting_for_queue == 0
    bench.release("x", "y")
    await asyncio.gather(*others)
    assert "a" not in bench.started
    await assert_nothing_left(controller, clock)


@pytest.mark.parametrize("option", ["share_job_by", "deduplicate_by"])
async def test_a_key_that_cannot_be_made_or_hashed_submits_nothing(
    option: str, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = RateController(1, clock=clock)
    controller.subscribe(recorder)
    failure = LookupError("no key")

    def broken(name: str) -> Hashable:
        raise failure

    def unhashable(name: str) -> Any:
        return [name]

    def wrapped(key_of: Callable[[str], Hashable]) -> Callable[[str], Awaitable[str]]:
        if option == "share_job_by":
            return controller.wrap(bench.job, share_job_by=key_of)
        return controller.wrap(bench.job, deduplicate_by=key_of)

    with pytest.raises(LookupError) as raised:
        await wrapped(broken)("a")
    assert raised.value is failure
    with pytest.raises(TypeError, match="unhashable"):
        await wrapped(unhashable)("a")

    assert recorder.events == []
    assert bench.started == []
    await assert_nothing_left(controller, clock)
