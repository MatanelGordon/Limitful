"""The base resource's rules for closing, entering and escalating."""

import asyncio
import contextvars
import sys
from typing import Any

import pytest

from limitful import (
    ControllerClosedError,
    JobInfo,
    LimitfulEvent,
    StateChanged,
    current_job,
)
from limitful._options import reset_current_job, set_current_job
from limitful._resource import CloseMode, Resource
from limitful.testing import settle


class Scripted(Resource):
    """Hooks that do what a test tells them to."""

    def __init__(self, name: str = "scripted") -> None:
        super().__init__(kind="scripted", name=name)
        self.log: list[str] = []
        self.jobs_seen: list[JobInfo | None] = []
        self.tags_seen: list[str] = []
        self.done = asyncio.Event()
        self.done.set()
        self.enter_gate: asyncio.Event | None = None
        self.enter_error: Exception | None = None
        self.begin_error: Exception | None = None
        self.close_error: BaseException | None = None
        self.leak_cancellation = False
        self.escalate_on_begin = False
        self.entries = 0
        self.waits = 0
        self.background_jobs: list[JobInfo | None] = []
        self.background: asyncio.Task[None] | None = None
        self.subscribe(self._note)

    def _note(self, event: LimitfulEvent) -> None:
        if isinstance(event, StateChanged):
            self.log.append(f"event:{event.current}")

    def _see(self, step: str) -> None:
        self.log.append(step)
        self.jobs_seen.append(current_job())
        self.tags_seen.append(_tag.get())

    async def _on_enter(self) -> None:
        self.entries += 1
        self.jobs_seen.append(current_job())
        self.tags_seen.append(_tag.get())
        self.background = asyncio.create_task(self._observe())
        if self.enter_gate is not None:
            await self.enter_gate.wait()
        if self.enter_error is not None:
            raise self.enter_error

    async def _observe(self) -> None:
        self.background_jobs.append(current_job())

    def _begin_close(self, mode: CloseMode) -> None:
        self._see(f"begin:{mode}")
        if self.begin_error is not None:
            raise self.begin_error

    def _escalate_close(self) -> None:
        self._see("escalate")

    async def _wait_closed(self) -> None:
        self.waits += 1
        self._see("wait")
        if self.leak_cancellation:
            job = asyncio.create_task(asyncio.Event().wait())
            job.cancel()
            await job
        await self.done.wait()
        if self.close_error is not None:
            raise self.close_error


_tag: contextvars.ContextVar[str] = contextvars.ContextVar("test_tag", default="none")


async def _closing(resource: Resource, mode: CloseMode = "drain") -> "asyncio.Task[None]":
    task = asyncio.create_task(resource.aclose(mode=mode))
    await settle()
    return task


# A: one caller gives up, another still receives the failure, and nothing is reported twice.
async def test_a_failure_one_caller_receives_is_not_reported_to_the_loop(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.done.clear()
    resource.close_error = OSError("no")
    leaving = await _closing(resource)
    staying = await _closing(resource)

    leaving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leaving
    resource.done.set()
    with pytest.raises(OSError):
        await staying

    assert loop_errors == []


# H: the last caller is cancelled in the tick after the closer failed.
async def test_a_failure_lost_to_a_late_cancellation_is_reported_once(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.done.clear()
    failure = OSError("no")
    resource.close_error = failure
    caller = await _closing(resource)
    assert resource._closer is not None
    # Runs after the caller's own wake-up was scheduled and before it resumes.
    resource._closer.add_done_callback(lambda _closer: caller.cancel())

    resource.done.set()
    with pytest.raises(asyncio.CancelledError):
        await caller
    await settle()

    assert [context["exception"] for context in loop_errors] == [failure]


# D: a CancelledError leaking from owned work must not look like the caller's cancellation.
async def test_a_leaked_cancellation_closes_and_fails_loudly(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.leak_cancellation = True

    with pytest.raises(RuntimeError, match="CancelledError") as info:
        await resource.aclose()
    with pytest.raises(RuntimeError):
        await resource.aclose()

    assert isinstance(info.value.__cause__, asyncio.CancelledError)
    assert resource._state == "closed"
    assert resource.waits == 1
    assert loop_errors == []


# F1: the entry error is raised only after the cleanup it started has finished.
async def test_a_failed_enter_waits_for_the_cleanup() -> None:
    resource = Scripted()
    resource.done.clear()
    resource.enter_error = ConnectionError("down")
    entering = asyncio.create_task(resource.__aenter__())
    await settle()
    assert not entering.done()

    resource.done.set()
    with pytest.raises(ConnectionError):
        await entering

    assert resource._state == "closed"


async def test_a_cleanup_failure_is_reported_and_the_entry_error_raised(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.enter_error = ConnectionError("down")
    failure = OSError("cleanup")
    resource.close_error = failure

    with pytest.raises(ConnectionError):
        await resource.__aenter__()
    await settle()

    assert [context["exception"] for context in loop_errors] == [failure]


async def test_a_failing_hook_during_entry_cleanup_is_reported(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.enter_error = ConnectionError("down")
    failure = KeyError("hook")
    resource.begin_error = failure

    with pytest.raises(ConnectionError):
        await resource.__aenter__()
    await settle()

    assert [context["exception"] for context in loop_errors] == [failure]
    assert resource._state == "closed"


# F2: start-up runs once, however often the resource is entered.
async def test_a_nested_entry_does_not_start_up_again() -> None:
    resource = Scripted()

    async with resource as outer, resource as inner:
        assert inner is outer

    assert resource.entries == 1
    assert resource._state == "closed"


async def test_a_second_entry_waits_for_the_first() -> None:
    resource = Scripted()
    resource.enter_gate = asyncio.Event()
    first = asyncio.create_task(resource.__aenter__())
    second = asyncio.create_task(resource.__aenter__())
    await settle()
    assert not first.done() and not second.done()

    resource.enter_gate.set()

    assert await first is resource and await second is resource
    assert resource.entries == 1
    await resource.aclose()


async def test_a_second_entry_fails_when_the_first_does() -> None:
    resource = Scripted()
    resource.enter_gate = asyncio.Event()
    resource.enter_error = ConnectionError("down")
    first = asyncio.create_task(resource.__aenter__())
    second = asyncio.create_task(resource.__aenter__())
    await settle()

    resource.enter_gate.set()

    with pytest.raises(ConnectionError):
        await first
    with pytest.raises(ControllerClosedError):
        await second
    assert resource.entries == 1


# F3: a close that completes during start-up means there is nothing to enter.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_a_close_during_start_up_fails_the_entry(mode: CloseMode) -> None:
    resource = Scripted("late")
    resource.enter_gate = asyncio.Event()
    entering = asyncio.create_task(resource.__aenter__())
    await settle()
    await resource.aclose(mode=mode)

    resource.enter_gate.set()

    with pytest.raises(ControllerClosedError) as info:
        await entering
    assert info.value.source == "late"


# I: StateChanged precedes whatever the close hook does, also when escalating.
async def test_the_state_changes_before_the_hooks_run() -> None:
    resource = Scripted()
    resource.done.clear()
    draining = await _closing(resource)
    escalating = await _closing(resource, "cancel-pending")

    resource.done.set()
    await asyncio.gather(draining, escalating)

    assert resource.log == [
        "event:draining",
        "begin:drain",
        "wait",
        "event:cancelling",
        "escalate",
        "event:closed",
    ]


async def test_cancel_pending_changes_the_state_before_the_hook() -> None:
    resource = Scripted()

    await resource.aclose(mode="cancel-pending")

    assert resource.log[:2] == ["event:cancelling", "begin:cancel-pending"]


# J: what a controller calls when a drain's grace period ends.
async def test_escalate_turns_a_drain_into_cancel_pending_once() -> None:
    resource = Scripted()
    resource.done.clear()
    draining = await _closing(resource)

    resource._escalate()
    resource._escalate()
    assert resource._state == "cancelling"
    resource.done.set()
    await draining

    assert resource.log.count("escalate") == 1
    assert resource.log.count("event:cancelling") == 1


async def test_escalate_does_nothing_unless_draining() -> None:
    running, cancelling = Scripted(), Scripted()
    running._escalate()
    assert (running._state, running.log) == ("running", [])

    cancelling.done.clear()
    closing = await _closing(cancelling, "cancel-pending")
    cancelling._escalate()
    cancelling.done.set()
    await closing
    cancelling._escalate()

    assert cancelling._state == "closed"
    assert "escalate" not in cancelling.log


# K1: shutdown does not run inside the job that happened to ask for it.
async def test_hooks_do_not_see_the_closing_caller_as_the_current_job() -> None:
    resource = Scripted()
    resource.done.clear()

    async def job(mode: CloseMode) -> None:
        set_current_job(JobInfo("j-1", "other", "closer", None))
        _tag.set("kept")
        if mode == "drain":
            await resource.__aenter__()
        await resource.aclose(mode=mode)
        assert current_job() is not None

    draining = asyncio.create_task(job("drain"))
    await settle()
    escalating = asyncio.create_task(job("cancel-pending"))
    await settle()
    resource.done.set()
    await asyncio.gather(draining, escalating)

    # Start-up, then the three close steps.
    assert resource.jobs_seen == [None, None, None, None]
    assert resource.background_jobs == [None]
    # Only the current job is cleared; other context (tracing, log fields) stays.
    assert resource.tags_seen == ["kept", "kept", "kept", "kept"]


async def test_a_replacement_closer_reports_its_own_lost_failure(
    loop_errors: list[dict[str, Any]],
) -> None:
    resource = Scripted()
    resource.done.clear()
    first = await _closing(resource)
    assert resource._closer is not None
    resource._closer.cancel()  # what a loop teardown does
    with pytest.raises(asyncio.CancelledError):
        await first

    failure = OSError("no")
    resource.close_error = failure
    leaving = await _closing(resource)
    leaving.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leaving
    resource.done.set()
    await settle()

    assert [context["exception"] for context in loop_errors] == [failure]


@pytest.mark.parametrize("failing", [False, True], ids=["entered", "entry-failed"])
async def test_the_entering_job_is_current_again_afterwards(failing: bool) -> None:
    resource = Scripted()
    resource.enter_error = ConnectionError("down") if failing else None
    info = JobInfo("j-1", "other", "caller", None)
    token = set_current_job(info)

    if failing:
        with pytest.raises(ConnectionError):
            await resource.__aenter__()
    else:
        await resource.__aenter__()

    assert current_job() is info
    assert resource.jobs_seen[0] is None
    reset_current_job(token)
    await resource.aclose()


def _use_eager_tasks() -> None:
    if sys.version_info >= (3, 12):
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    else:
        pytest.skip("eager task factories arrived in Python 3.12")


def _close_from_listener(resource: Resource, state: str) -> "list[asyncio.Task[None]]":
    started: list[asyncio.Task[None]] = []

    def listener(event: LimitfulEvent) -> None:
        if isinstance(event, StateChanged) and event.current == state and not started:
            started.append(asyncio.create_task(resource.aclose(mode="cancel-pending")))

    resource.subscribe(listener)
    return started


@pytest.mark.parametrize("eager", [False, True], ids=["lazy-tasks", "eager-tasks"])
async def test_a_listener_can_escalate_from_inside_the_change_to_draining(eager: bool) -> None:
    if eager:
        _use_eager_tasks()
    resource = Scripted()
    started = _close_from_listener(resource, "draining")

    await resource.aclose()
    await asyncio.gather(*started)

    assert resource.log == [
        "event:draining",
        "begin:drain",
        "event:cancelling",
        "escalate",
        "wait",
        "event:closed",
    ]


@pytest.mark.parametrize("eager", [False, True], ids=["lazy-tasks", "eager-tasks"])
async def test_a_listener_can_close_from_inside_the_change_to_closed(
    eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    if eager:
        _use_eager_tasks()
    resource = Scripted()
    started = _close_from_listener(resource, "closed")

    await resource.aclose()
    await asyncio.gather(*started)

    assert len(started) == 1
    assert (resource._state, resource.waits, loop_errors) == ("closed", 1, [])


@pytest.mark.parametrize("state", ["draining", "cancelling"])
async def test_an_eager_close_from_a_listener_does_not_run_ahead_of_the_hook(state: str) -> None:
    _use_eager_tasks()
    resource = Scripted()
    started: list[asyncio.Task[None]] = []

    def listener(event: LimitfulEvent) -> None:
        if isinstance(event, StateChanged) and event.current == state:
            started.append(asyncio.create_task(resource.aclose()))

    resource.subscribe(listener)

    await resource.aclose(mode="drain" if state == "draining" else "cancel-pending")
    await asyncio.gather(*started)

    assert resource.log.index("wait") > resource.log.index(
        "begin:drain" if state == "draining" else "begin:cancel-pending"
    )


async def test_an_escalation_asked_for_during_the_change_runs_after_the_hook() -> None:
    resource = Scripted()
    resource.done.clear()

    def listener(event: LimitfulEvent) -> None:
        if isinstance(event, StateChanged) and event.current == "draining":
            resource._escalate()

    resource.subscribe(listener)
    closing = await _closing(resource)
    resource.done.set()
    await closing

    assert resource.log[:4] == ["event:draining", "begin:drain", "event:cancelling", "escalate"]


async def test_a_held_escalation_survives_a_failing_hook() -> None:
    resource = Scripted()
    resource.begin_error = KeyError("hook")

    def listener(event: LimitfulEvent) -> None:
        if isinstance(event, StateChanged) and event.current == "draining":
            resource._escalate()

    resource.subscribe(listener)
    with pytest.raises(KeyError):
        await resource.aclose()
    await settle()

    assert resource.log.count("escalate") == 1
    assert resource._state == "closed"
