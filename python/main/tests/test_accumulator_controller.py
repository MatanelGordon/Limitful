"""A borrowed controller that gates every batch call."""

import asyncio
import functools
import sys
from collections.abc import Awaitable, Callable, Sequence
from functools import partial
from types import SimpleNamespace
from typing import Any, TypeVar, TypeVarTuple

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    BatchFinished,
    BatchStarted,
    Compensation,
    Controller,
    DynamicGroupController,
    Err,
    Group,
    GroupConfig,
    GroupedRateController,
    JobCancelledError,
    JobFinished,
    JobInfo,
    LimitfulEvent,
    QueueFullError,
    RetryExhaustedError,
    TaskFailedError,
    TimedOutError,
    capture,
    current_job,
)
from limitful._options import reset_current_job, set_current_job
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)

T = TypeVar("T")
Ts = TypeVarTuple("Ts")


class Gate:
    """A stand-in controller: `limit` slots, and jobs that run in their own task."""

    name = "gate"

    def __init__(
        self,
        limit: int = 1,
        *,
        reject: Exception | None = None,
        cancel_job_after: asyncio.Event | None = None,
    ) -> None:
        self._slots = asyncio.Semaphore(limit)
        self.reject = reject
        self.cancel_job_after = cancel_job_after
        self.runs = 0
        self.closed = False

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        if self.reject is not None:
            raise self.reject
        await self._slots.acquire()
        self.runs += 1
        job = asyncio.ensure_future(fn(*args))
        job.add_done_callback(lambda _: self._slots.release())
        watched: set[asyncio.Future[Any]] = {job}
        if self.cancel_job_after is not None:
            watched.add(asyncio.ensure_future(self.cancel_job_after.wait()))
        try:
            done, _ = await asyncio.wait(watched, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            job.cancel()  # as D-248: do not wait for the job to unwind
            raise
        finally:
            for other in watched - {job}:
                other.cancel()
        if job in done:
            return job.result()
        job.cancel()
        raise TimedOutError("execution", source=self.name)


def test_the_stand_in_is_a_controller(kind: Kind) -> None:
    gate: Controller = Gate()
    assert gate.name == "gate"


# AA-021: the controller governs batch calls without changing how batches form
async def test_the_controller_bounds_concurrent_batches(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    gate = Gate(2)
    async with make(
        kind, batch, clock=clock, size=2, max_concurrent_batches=4, controller=gate
    ) as acc:
        tasks = await start(acc, *"abcdefgh")
        assert batch.calls == [["a", "b"], ["c", "d"]]
        await batch.release()
        assert batch.calls[-1] == ["e", "f"]
        await batch.open()

    assert batch.peak == 2
    assert gate.runs == 4
    assert [task.result() for task in tasks] == list("ABCDEFGH")


# AA-021: the accumulator borrows the controller and never closes it
async def test_the_controller_is_left_open(kind: Kind, clock: ManualClock) -> None:
    gate = Gate()
    async with make(kind, Batch(), clock=clock, size=1, controller=gate) as acc:
        await acc.submit("a")
    assert not gate.closed
    assert await gate.run(asyncio.sleep, 0, 5) == 5


# AA-032: manual flush does not bypass the controller's admission
async def test_flush_waits_for_the_controller(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    gate = Gate(1)
    hold = asyncio.Event()
    blocker = asyncio.create_task(gate.run(hold.wait))
    async with make(kind, batch, clock=clock, size=5, controller=gate) as acc:
        tasks = await start(acc, "a")
        flush = asyncio.create_task(acc.flush())
        await settle()
        assert batch.calls == []
        assert not flush.done()

        hold.set()
        await settle()
        assert batch.calls == [["a"]]
        assert flush.done()
        assert tasks[0].result() == "A"
    await blocker


# AA-016, AA-013: an item waiting for the controller has not begun executing
async def test_items_waiting_for_the_controller_can_still_leave(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    gate = Gate(1)
    hold = asyncio.Event()
    blocker = asyncio.create_task(gate.run(hold.wait))
    async with make(
        kind, batch, clock=clock, size=3, controller=gate, queue_wait_timeout=5.0
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")
        assert recorder.of_type(BatchStarted) == []

        tasks[0].cancel()
        await clock.advance(5.0)
        assert all(task.done() for task in tasks)
        assert isinstance(tasks[1].exception(), TimedOutError)
        # With nobody left, the batch never starts.
        hold.set()
        await settle()
        assert batch.calls == []
        assert acc.snapshot().in_flight_batches == 0
    await blocker
    assert gate.runs == 1
    assert clock.pending_timers == 0


# AA-016: the batch carries only the items still wanted when the controller starts it
async def test_a_batch_starts_without_the_items_that_left(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    gate = Gate(1)
    hold = asyncio.Event()
    blocker = asyncio.create_task(gate.run(hold.wait))
    async with make(kind, batch, clock=clock, size=3, controller=gate) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")
        tasks[1].cancel()
        await settle()
        hold.set()
        await settle()
        assert batch.calls == [["a", "c"]]
    await blocker
    assert [event.size for event in recorder.of_type(BatchStarted)] == [2]


# AA-021: a controller that refuses a batch fails its items with the controller's error
async def test_a_controller_rejection_fails_the_items(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    refused = QueueFullError(source="gate")
    batch = Batch()
    async with make(kind, batch, clock=clock, size=2, controller=Gate(reject=refused)) as acc:
        acc.subscribe(recorder)
        outcomes = await asyncio.gather(capture(acc.submit("a")), capture(acc.submit("b")))

    assert batch.calls == []
    for outcome in outcomes:
        assert isinstance(outcome, Err)
        # The controller's outcome, not a failure of the batch function.
        assert type(outcome.error) is QueueFullError
        assert outcome.error.source == "gate"
        assert outcome.error is not refused
    first, second = (outcome.error for outcome in outcomes if isinstance(outcome, Err))
    assert first is not second
    assert recorder.of_type(BatchStarted) == []
    assert recorder.of_type(BatchFinished) == []
    assert [event.outcome for event in recorder.of_type(JobFinished)] == ["failed", "failed"]
    assert loop_errors == []


# AA-021: a batch function that raises under a controller is still the job's failure
async def test_a_failure_under_a_controller_is_a_task_failure(
    kind: Kind, clock: ManualClock
) -> None:
    boom = RuntimeError("down")

    def raise_boom(_items: Sequence[str]) -> list[str]:
        raise boom

    async with make(kind, Batch(raise_boom), clock=clock, size=1, controller=Gate()) as acc:
        outcome = await capture(acc.submit("a"))
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is boom


# With a stand-in controller, as D-248: the callers hear of its timeout at once,
# while the batch keeps its slot until the function has really ended.
async def test_a_controller_timeout_releases_the_callers_and_keeps_the_slot(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    expire = asyncio.Event()
    unwound = asyncio.Event()
    contexts: list[Compensation[str, str]] = []

    async def slow_to_stop(items: Sequence[str]) -> list[str | Exception]:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await unwound.wait()
        return [item.upper() for item in items]

    async def compensate(context: Compensation[str, str]) -> None:
        contexts.append(context)

    async with make(
        kind,
        slow_to_stop,
        clock=clock,
        size=1,
        controller=Gate(cancel_job_after=expire),
        compensate=compensate,
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a")
        expire.set()
        error = await failure_of(tasks[0])
        assert isinstance(error, TimedOutError)
        assert error.source == "gate"
        assert acc.snapshot().in_flight_batches == 1
        assert recorder.of_type(BatchFinished) == []
        assert contexts == []

        expire.clear()
        unwound.set()
        await settle()
        assert acc.snapshot().in_flight_batches == 0

    assert recorder.of_type(BatchFinished)[0].outcome == "timed-out"
    (affected,) = contexts[0].affected
    assert (affected.reason, affected.result) == ("batch-timed-out", "A")


# With a stand-in controller that gives up without stopping its job.
async def test_cancel_pending_waits_for_a_job_the_controller_abandoned(
    kind: Kind, clock: ManualClock
) -> None:
    finish = asyncio.Event()
    jobs: list[asyncio.Future[Any]] = []

    class Abandoning:
        name = "abandoning"

        async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
            jobs.append(asyncio.ensure_future(fn(*args)))
            await asyncio.sleep(0)
            raise TimedOutError("execution", source=self.name)

    async def held(items: Sequence[str]) -> list[str | Exception]:
        await finish.wait()
        return list(items)

    acc = make(kind, held, clock=clock, size=1, controller=Abandoning())
    tasks = await start(acc, "a")
    assert isinstance(await failure_of(tasks[0]), TimedOutError)

    closing = asyncio.create_task(acc.aclose(mode="cancel-pending"))
    await settle()
    assert not closing.done()

    finish.set()
    await settle()
    assert closing.done()
    assert jobs[0].done()


# AA-019: cancel-pending reaches a batch running under a controller and waits for its end
async def test_cancel_pending_through_a_controller(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    unwound = asyncio.Event()

    async def slow_to_stop(items: Sequence[str]) -> list[str | Exception]:
        try:
            await asyncio.Event().wait()
        finally:
            await unwound.wait()
        return list(items)

    acc = make(kind, slow_to_stop, clock=clock, size=1, controller=Gate())
    tasks = await start(acc, "a", "b")
    close = asyncio.create_task(acc.aclose(mode="cancel-pending"))
    await settle()

    stages = [(await failure_of(task)).stage for task in tasks]  # type: ignore[attr-defined]  # all are JobCancelledError
    assert stages == ["executing", "queued"]
    assert not close.done()
    unwound.set()
    await settle()
    assert close.done()
    assert loop_errors == []
    assert len(asyncio.all_tasks()) == 1


# AA-019: a batch still waiting at the controller is cancelled as queued work
async def test_cancel_pending_cancels_a_batch_waiting_for_the_controller(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch()
    gate = Gate(1)
    hold = asyncio.Event()
    blocker = asyncio.create_task(gate.run(hold.wait))
    acc = make(kind, batch, clock=clock, size=1, controller=gate)
    tasks = await start(acc, "a")

    await acc.aclose(mode="cancel-pending")

    error = await failure_of(tasks[0])
    assert isinstance(error, JobCancelledError)
    assert error.stage == "queued"
    hold.set()
    await blocker
    assert batch.calls == []
    assert gate.runs == 1


class Forgetful:
    """A broken controller that answers without running anything."""

    name = "forgetful"

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        return None  # type: ignore[return-value]  # the point of this double


# AA-020: even a controller that never calls the batch leaves no caller waiting
async def test_a_controller_that_skips_the_call_fails_the_items(
    kind: Kind, clock: ManualClock
) -> None:
    from limitful import ContractViolationError

    async with make(kind, Batch(), clock=clock, size=1, controller=Forgetful()) as acc:
        with pytest.raises(ContractViolationError):
            await acc.submit("a")


class Retrying:
    """A stand-in controller that calls the batch a second time after a pause."""

    name = "retrying"

    def __init__(self, clock: ManualClock, pause: float) -> None:
        self._clock = clock
        self._pause = pause

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        try:
            return await fn(*args)
        except OSError:
            await self._clock.sleep_until(self._clock.now() + self._pause)
            return await fn(*args)


def failing_once() -> Batch:
    calls: list[int] = []

    def result(items: Sequence[str]) -> list[str | Exception]:
        calls.append(1)
        if len(calls) == 1:
            raise OSError("first attempt")
        return [item.upper() for item in items]

    return Batch(result)


# With a stand-in controller: a second attempt is still the same batch.
async def test_a_controller_may_call_the_batch_again(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = failing_once()
    async with make(kind, batch, clock=clock, size=1, controller=Retrying(clock, 5.0)) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a")
        await clock.advance(5.0)

        assert await tasks[0] == "A"
    assert batch.calls == [["a"], ["a"]]
    assert len(recorder.of_type(BatchStarted)) == 1
    assert [event.outcome for event in recorder.of_type(BatchFinished)] == ["succeeded"]


# With a stand-in controller: the batch timeout also runs between its attempts.
async def test_a_batch_timeout_applies_between_attempts(kind: Kind, clock: ManualClock) -> None:
    batch = failing_once()
    async with make(
        kind,
        batch,
        clock=clock,
        size=1,
        controller=Retrying(clock, 5.0),
        batch_execution_timeout=2.0,
    ) as acc:
        tasks = await start(acc, "a")
        await clock.advance(2.0)
        assert isinstance(await failure_of(tasks[0]), TimedOutError)
        await clock.advance(3.0)
    assert len(batch.calls) == 2


# With a stand-in controller: cancel-pending does not sit out its backoff.
async def test_cancel_pending_ends_a_batch_between_attempts(kind: Kind, clock: ManualClock) -> None:
    batch = failing_once()
    acc = make(kind, batch, clock=clock, size=1, controller=Retrying(clock, 5.0))
    tasks = await start(acc, "a")
    closing = asyncio.create_task(acc.aclose(mode="cancel-pending"))
    await settle()

    assert closing.done()
    error = await failure_of(tasks[0])
    assert isinstance(error, JobCancelledError)
    assert error.stage == "executing"
    assert len(batch.calls) == 1
    assert clock.pending_timers == 0


# A controller that wraps the batch's failure changes what callers get, but the
# batch's work was not abandoned, so there is nothing to compensate (D-188).
async def test_a_wrapped_batch_failure_is_not_compensated(kind: Kind, clock: ManualClock) -> None:
    class Wrapping:
        name = "wrapping"

        async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
            try:
                return await fn(*args)
            except OSError as error:
                raise RetryExhaustedError("gave up", [error]) from error

    compensated: list[object] = []

    async def compensate(context: object) -> None:
        compensated.append(context)

    batch = failing_once()
    async with make(
        kind, batch, clock=clock, size=1, controller=Wrapping(), compensate=compensate
    ) as acc:
        tasks = await start(acc, "a")
        assert isinstance(await failure_of(tasks[0]), RetryExhaustedError)
    assert compensated == []


# A loop may start tasks eagerly. Library tasks must still not run inside the
# caller of the moment, or a shutdown begun by a listener could miss a batch.
@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager tasks arrived in Python 3.12")
async def test_eager_task_factory_does_not_change_behaviour(kind: Kind, clock: ManualClock) -> None:
    loop = asyncio.get_running_loop()
    if sys.version_info >= (3, 12):
        loop.set_task_factory(asyncio.eager_task_factory)
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1, interval=0.5, queue_wait_timeout=1.0)
    closing: list[asyncio.Task[None]] = []

    def close_on_start(event: LimitfulEvent) -> None:
        if isinstance(event, BatchStarted):
            closing.append(loop.create_task(acc.aclose(mode="cancel-pending")))

    acc.subscribe(close_on_start)
    tasks = await start(acc, "a")

    error = await failure_of(tasks[0])
    assert isinstance(error, JobCancelledError)
    assert batch.running == 0
    assert closing[0].done()
    assert clock.pending_timers == 0


# With a stand-in controller: its own exception reaches every caller as it is.
@pytest.mark.parametrize("refusal", [RuntimeError("no room"), asyncio.CancelledError()])
async def test_a_controller_that_raises_something_else(
    kind: Kind, clock: ManualClock, refusal: BaseException
) -> None:
    class Raising:
        name = "raising"

        async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
            raise refusal

    batch = Batch()
    async with make(kind, batch, clock=clock, size=2, controller=Raising()) as acc:
        tasks = await start(acc, "a", "b")

    assert batch.calls == []
    errors = [await failure_of(task) for task in tasks]
    if isinstance(refusal, RuntimeError):
        assert errors == [refusal, refusal]
    else:
        assert [type(error) for error in errors] == [JobCancelledError, JobCancelledError]
        assert errors[0] is not errors[1]


# With a stand-in controller that ignores cancellation: items that timed out
# while it held them are still never executed (INV-7).
async def test_a_batch_nobody_waits_for_is_never_called(kind: Kind, clock: ManualClock) -> None:
    go = asyncio.Event()

    class Stubborn:
        name = "stubborn"

        async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
            while not go.is_set():
                try:
                    await go.wait()
                except asyncio.CancelledError:
                    continue
            return await fn(*args)

    batch = Batch()
    async with make(
        kind,
        batch,
        clock=clock,
        size=1,
        interval=0.5,
        controller=Stubborn(),
        queue_wait_timeout=1.0,
    ) as acc:
        tasks = await start(acc, "a")
        await clock.advance(1.0)
        assert isinstance(await failure_of(tasks[0]), TimedOutError)
        go.set()
        await settle()

    assert batch.calls == []


# What the accumulator starts serves many callers, so it belongs to no job, not
# even the one the accumulator happened to be built in (a controller could take
# the batch for a call from inside that job).
async def test_batches_do_not_inherit_the_job_that_built_the_accumulator(
    kind: Kind, clock: ManualClock
) -> None:
    seen: list[JobInfo | None] = []

    class Looking(Gate):
        async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
            seen.append(current_job())
            return await super().run(fn, *args)

    outer = JobInfo("outer", "someone", "task", None)
    token = set_current_job(outer)
    try:
        acc = make(kind, Batch(), clock=clock, size=1, controller=Looking())
        async with acc:
            await start(acc, "a")
            assert current_job() is outer
    finally:
        reset_current_job(token)

    assert seen == [None]


def _grouped() -> GroupedRateController:
    return GroupedRateController(groups={"a": Group(concurrency=1)}, default_group="a")


def _dynamic() -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=lambda _key: GroupConfig.rate(1, max_queued=1),
        idle_time_to_live=1.0,
        max_active_groups=2,
    )


@pytest.mark.parametrize("build", [_grouped, _dynamic])
async def test_a_controller_whose_run_needs_a_group_is_refused_at_construction(
    kind: Kind, build: Callable[[], object]
) -> None:
    controller = build()

    with pytest.raises(TypeError) as refused:
        make(kind, Batch(), clock=ManualClock(), controller=controller)

    assert f"{type(controller).__name__}.run" in str(refused.value)
    assert "'group'" in str(refused.value)


class _NoArguments:
    name = "no-arguments"

    async def run(self, fn: Callable[[], Awaitable[T]], /) -> T:
        return await fn()


class _OptionalKeywords:
    name = "optional-keywords"

    async def run(
        self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts, group: str = "a", **rest: object
    ) -> T:
        return await fn(*args)


def _chooses_the_group() -> object:
    grouped = _grouped()
    return SimpleNamespace(name="chosen", run=partial(grouped.run, group="a"))


def _wraps_a_grouped_run() -> object:
    grouped = _grouped()

    @functools.wraps(grouped.run)
    async def run(fn: Callable[[], Awaitable[T]], /) -> T:
        return await grouped.run(fn, group="a")

    return SimpleNamespace(name="wrapped", run=run)


def _unreadable_signature() -> object:
    return SimpleNamespace(name="unreadable", run=min)


@pytest.mark.parametrize(
    "build",
    [_NoArguments, _OptionalKeywords, _chooses_the_group, _wraps_a_grouped_run],
)
async def test_a_callers_own_controller_is_accepted_and_runs_the_batch(
    kind: Kind, build: Callable[[], object]
) -> None:
    clock = ManualClock()
    batch = Batch()
    acc = make(kind, batch, clock=clock, size=1, controller=build())

    (task,) = await start(acc, "a")

    assert task.result() == "A"


async def test_a_run_whose_signature_cannot_be_read_is_accepted(kind: Kind) -> None:
    make(kind, Batch(), clock=ManualClock(), controller=_unreadable_signature())


class _UnreadableRun:
    """`run` can be called, but reading its signature fails."""

    name = "unreadable-run"

    @property
    def __signature__(self) -> object:
        raise NameError("name 'Callable' is not defined")

    async def __call__(self, fn: Callable[[], Awaitable[T]], /) -> T:
        return await fn()


async def test_a_signature_that_fails_to_read_does_not_fail_construction(kind: Kind) -> None:
    controller = SimpleNamespace(name="unreadable", run=_UnreadableRun())

    make(kind, Batch(), clock=ManualClock(), controller=controller)


# Compiled apart, without this module's imports: an unquoted annotation naming a
# type-only import can be defined from Python 3.14 on, and reading it raises.
_DEFERRED = """
class Deferred:
    name = "deferred"

    async def run(self, fn: Callable[[], Awaitable[object]]) -> object:
        return await fn()


class DeferredNeedsGroup:
    name = "deferred-needs-group"

    async def run(self, fn: Callable[[], Awaitable[object]], *, group: str) -> object:
        return await fn()
"""


def _deferred(name: str) -> object:
    namespace: dict[str, Any] = {"__name__": "deferred_controllers"}
    exec(compile(_DEFERRED, "<deferred>", "exec", dont_inherit=True), namespace)  # noqa: S102
    return namespace[name]()


@pytest.mark.skipif(sys.version_info < (3, 14), reason="annotations are deferred from 3.14")
async def test_a_controller_with_type_only_annotations_is_accepted(kind: Kind) -> None:
    acc = make(kind, Batch(), clock=ManualClock(), size=1, controller=_deferred("Deferred"))

    (task,) = await start(acc, "a")

    assert task.result() == "A"


@pytest.mark.skipif(sys.version_info < (3, 14), reason="annotations are deferred from 3.14")
async def test_type_only_annotations_do_not_hide_a_run_a_batch_cannot_call(kind: Kind) -> None:
    with pytest.raises(TypeError, match=r"DeferredNeedsGroup\.run.*'group'"):
        make(kind, Batch(), clock=ManualClock(), controller=_deferred("DeferredNeedsGroup"))


class _BrokenRun:
    @property
    def run(self) -> object:
        raise RuntimeError("not connected")


async def test_a_run_that_cannot_be_read_is_refused_with_a_type_error(kind: Kind) -> None:
    with pytest.raises(TypeError, match=r"_BrokenRun\.run.*not connected"):
        make(kind, Batch(), clock=ManualClock(), controller=_BrokenRun())
