"""The base resource's rules for closing, entering and escalating."""

import asyncio
import contextvars
from typing import Any

import pytest

from limitful import (
    ControllerClosedError,
    JobInfo,
    LimitfulEvent,
    StateChanged,
    current_job,
)
from limitful._options import set_current_job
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
        if self.enter_gate is not None:
            await self.enter_gate.wait()
        if self.enter_error is not None:
            raise self.enter_error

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
        await resource.aclose(mode=mode)
        assert current_job() is not None

    draining = asyncio.create_task(job("drain"))
    await settle()
    escalating = asyncio.create_task(job("cancel-pending"))
    await settle()
    resource.done.set()
    await asyncio.gather(draining, escalating)

    assert resource.jobs_seen == [None, None, None]
    # Only the current job is cleared; other context (tracing, log fields) stays.
    assert resource.tags_seen == ["kept", "kept", "kept"]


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
