"""The shared lifecycle, exercised through a minimal resource with a real queue."""

import asyncio
from typing import Any

import pytest

from limitful import (
    ControllerClosedError,
    JobCancelledError,
    LimitfulEvent,
    StateChanged,
)
from limitful._resource import CloseMode, Resource
from limitful.testing import EventRecorder, ManualClock, settle


class FakeResource(Resource):
    """One running slot and a queue, enough to tell drain from cancel-pending."""

    def __init__(
        self,
        name: str | None = None,
        clock: ManualClock | None = None,
        *,
        close_error: Exception | None = None,
        enter_error: BaseException | None = None,
        begin_error: Exception | None = None,
    ) -> None:
        super().__init__(kind="fake-resource", name=name, clock=clock)
        self.calls: list[str] = []
        self.queue: list[asyncio.Future[str]] = []
        self.running: list[asyncio.Future[str]] = []
        self._idle = asyncio.Event()
        self._idle.set()
        self._close_error = close_error
        self._enter_error = enter_error
        self._begin_error = begin_error
        self.entered = asyncio.Event()
        self.enter_gate: asyncio.Event | None = None

    def submit(self) -> "asyncio.Future[str]":
        self._bind_loop()
        if self._state != "running":
            raise ControllerClosedError(source=self.name)
        future: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        (self.queue if self.running else self.running).append(future)
        self._idle.clear()
        return future

    def finish(self) -> None:
        """End the running job and start the next queued one."""
        self.running.pop(0).set_result("done")
        if self.queue:
            self.running.append(self.queue.pop(0))
        if not self.running:
            self._idle.set()

    def _cancel_queued(self) -> None:
        for future in self.queue:
            future.set_exception(JobCancelledError("queued", source=self.name))
        self.queue.clear()

    async def _on_enter(self) -> None:
        self.calls.append("enter")
        self.entered.set()
        if self.enter_gate is not None:
            await self.enter_gate.wait()
        if self._enter_error is not None:
            raise self._enter_error

    def _begin_close(self, mode: CloseMode) -> None:
        self.calls.append(f"begin:{mode}")
        if self._begin_error is not None:
            raise self._begin_error
        if mode == "cancel-pending":
            self._cancel_queued()

    def _escalate_close(self) -> None:
        self.calls.append("escalate")
        self._cancel_queued()

    async def _wait_closed(self) -> None:
        self.calls.append("wait")
        await self._idle.wait()
        if self._close_error is not None:
            raise self._close_error


def _states(recorder: EventRecorder) -> list[tuple[str, str]]:
    return [(event.previous, event.current) for event in recorder.of_type(StateChanged)]


def test_a_given_name_is_kept() -> None:
    assert FakeResource("payments").name == "payments"


def test_generated_names_are_numbered_per_kind() -> None:
    first, second = FakeResource().name, FakeResource().name

    assert first.startswith("fake-resource-") and second.startswith("fake-resource-")
    assert int(second.rsplit("-", 1)[1]) == int(first.rsplit("-", 1)[1]) + 1


@pytest.mark.parametrize(("name", "kind"), [("", ValueError), (3, TypeError)])
def test_a_bad_name_is_refused(name: object, kind: type[Exception]) -> None:
    with pytest.raises(kind, match="name"):
        FakeResource(name)  # type: ignore[arg-type]  # the untyped caller's mistake


def test_construction_needs_no_loop() -> None:
    resource = FakeResource()

    with resource.subscribe(lambda _event: None):
        pass


# LC-001 (base lifecycle only): a drain returns once queued and running work has ended.
async def test_drain_waits_for_queued_and_running_work(recorder: EventRecorder) -> None:
    resource = FakeResource()
    resource.subscribe(recorder)
    first, second = resource.submit(), resource.submit()

    closing = asyncio.create_task(resource.aclose())
    await settle()
    resource.finish()
    await settle()
    assert not closing.done()
    resource.finish()
    await closing

    assert (first.result(), second.result()) == ("done", "done")
    assert _states(recorder) == [("running", "draining"), ("draining", "closed")]


# LC-002 (base lifecycle only): cancel-pending reaches the hook, which cancels queued work, and
# the base waits for the rest. Under D-248 a controller also stops running work.
async def test_cancel_pending(recorder: EventRecorder) -> None:
    resource = FakeResource()
    resource.subscribe(recorder)
    running, queued = resource.submit(), resource.submit()

    closing = asyncio.create_task(resource.aclose(mode="cancel-pending"))
    await settle()
    with pytest.raises(JobCancelledError):
        queued.result()
    assert not closing.done()
    resource.finish()
    await closing

    assert running.result() == "done"
    assert _states(recorder) == [("running", "cancelling"), ("cancelling", "closed")]


# LC-004 (base lifecycle only): both modes refuse new work at once.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_no_new_work_once_closing(mode: CloseMode) -> None:
    resource = FakeResource()
    resource.submit()
    closing = asyncio.create_task(resource.aclose(mode=mode))
    await settle()

    with pytest.raises(ControllerClosedError):
        resource.submit()

    resource.finish()
    await closing
    with pytest.raises(ControllerClosedError):
        resource.submit()


# LC-010 (base lifecycle only): cancel-pending during a drain runs the escalation hook, which
# cancels what is still queued. What happens to running work is the controller's (D-248).
async def test_cancel_pending_escalates_a_drain(recorder: EventRecorder) -> None:
    resource = FakeResource()
    resource.subscribe(recorder)
    running, queued = resource.submit(), resource.submit()
    draining = asyncio.create_task(resource.aclose())
    await settle()

    escalating = asyncio.create_task(resource.aclose(mode="cancel-pending"))
    await settle()
    with pytest.raises(JobCancelledError):
        queued.result()
    assert not draining.done() and not escalating.done()
    resource.finish()
    await asyncio.gather(draining, escalating)

    assert running.result() == "done"
    assert resource.calls == ["begin:drain", "wait", "escalate"]
    assert _states(recorder) == [
        ("running", "draining"),
        ("draining", "cancelling"),
        ("cancelling", "closed"),
    ]


# LC-011 (base lifecycle only): a drain after cancel-pending restores nothing.
async def test_drain_after_cancel_pending_changes_nothing(recorder: EventRecorder) -> None:
    resource = FakeResource()
    resource.subscribe(recorder)
    resource.submit()
    queued = resource.submit()
    cancelling = asyncio.create_task(resource.aclose(mode="cancel-pending"))
    await settle()

    draining = asyncio.create_task(resource.aclose(mode="drain"))
    await settle()
    assert not draining.done()
    resource.finish()
    await asyncio.gather(cancelling, draining)

    with pytest.raises(JobCancelledError):
        queued.result()
    assert resource.calls == ["begin:cancel-pending", "wait"]
    assert _states(recorder) == [("running", "cancelling"), ("cancelling", "closed")]


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_repeating_a_mode_awaits_the_same_shutdown(mode: CloseMode) -> None:
    resource = FakeResource()
    resource.submit()
    first = asyncio.create_task(resource.aclose(mode=mode))
    second = asyncio.create_task(resource.aclose(mode=mode))
    await settle()
    assert not first.done() and not second.done()

    resource.finish()
    await asyncio.gather(first, second)
    await resource.aclose(mode=mode)

    assert resource.calls == [f"begin:{mode}", "wait"]


async def test_closed_is_final(recorder: EventRecorder) -> None:
    resource = FakeResource()
    await resource.aclose()
    resource.subscribe(recorder)

    await resource.aclose()
    await resource.aclose(mode="cancel-pending")

    assert resource.calls == ["begin:drain", "wait"]
    assert recorder.events == []
    with pytest.raises(RuntimeError, match="closed"):
        resource._transition("running")


async def test_a_cancelled_aclose_leaves_the_resource_closing(recorder: EventRecorder) -> None:
    resource = FakeResource()
    resource.subscribe(recorder)
    running, queued = resource.submit(), resource.submit()
    closing = asyncio.create_task(resource.aclose())
    await settle()

    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    assert not running.done() and not queued.done()
    with pytest.raises(ControllerClosedError):
        resource.submit()

    again = asyncio.create_task(resource.aclose())
    await settle()
    assert not again.done()
    resource.finish()
    resource.finish()
    await again

    assert resource.calls == ["begin:drain", "wait"]
    assert _states(recorder) == [("running", "draining"), ("draining", "closed")]


async def test_shutdown_completes_even_when_nobody_waits_any_more() -> None:
    resource = FakeResource()
    resource.submit()
    closing = asyncio.create_task(resource.aclose())
    await settle()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    resource.finish()
    await settle()

    assert resource._state == "closed"


async def test_a_wait_cancelled_by_the_timeout_can_escalate() -> None:
    clock = ManualClock()
    resource = FakeResource(clock=clock)
    resource.submit()
    queued = resource.submit()

    async def stop() -> None:
        closing = asyncio.create_task(resource.aclose())
        await clock.sleep_until(30.0)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        await resource.aclose(mode="cancel-pending")

    stopping = asyncio.create_task(stop())
    await clock.advance(30.0)
    with pytest.raises(JobCancelledError):
        queued.result()
    resource.finish()
    await stopping


async def test_a_new_closer_replaces_a_cancelled_one() -> None:
    resource = FakeResource()
    resource.submit()
    closing = asyncio.create_task(resource.aclose())
    await settle()
    assert resource._closer is not None
    resource._closer.cancel()  # what a loop being torn down does to owned tasks
    with pytest.raises(asyncio.CancelledError):
        await closing

    again = asyncio.create_task(resource.aclose())
    await settle()
    resource.finish()
    await again

    assert resource._state == "closed"


async def test_a_failed_shutdown_reaches_every_caller(loop_errors: list[dict[str, Any]]) -> None:
    failure = OSError("could not deregister")
    resource = FakeResource(close_error=failure)

    first = asyncio.create_task(resource.aclose())
    second = asyncio.create_task(resource.aclose())
    results = await asyncio.gather(first, second, return_exceptions=True)
    with pytest.raises(OSError):
        await resource.aclose()

    assert list(results) == [failure, failure]
    assert resource._state == "closed"
    assert loop_errors == []


async def test_a_failed_shutdown_nobody_awaits_is_reported(
    loop_errors: list[dict[str, Any]],
) -> None:
    failure = OSError("could not deregister")
    resource = FakeResource(close_error=failure)
    resource.submit()
    closing = asyncio.create_task(resource.aclose())
    await settle()
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing

    resource.finish()
    await settle()

    assert [context["exception"] for context in loop_errors] == [failure]


async def test_a_failing_begin_hook_still_ends_closed() -> None:
    resource = FakeResource(begin_error=KeyError("bug"))

    with pytest.raises(KeyError):
        await resource.aclose()
    await resource.aclose()

    assert resource._state == "closed"


async def test_an_unknown_mode_is_refused_and_changes_nothing() -> None:
    resource = FakeResource()

    with pytest.raises(ValueError, match="mode"):
        await resource.aclose(mode="abort")  # type: ignore[arg-type]  # the untyped caller

    assert resource._state == "running"


async def test_async_with_enters_and_drains() -> None:
    async with FakeResource() as resource:
        future = resource.submit()
        resource.finish()

    assert future.result() == "done"
    assert resource.calls == ["enter", "begin:drain", "wait"]


async def test_async_with_drains_when_the_block_raises() -> None:
    resource = FakeResource()

    with pytest.raises(LookupError):
        async with resource:
            raise LookupError

    assert resource._state == "closed"


async def test_a_closed_resource_cannot_be_entered() -> None:
    resource = FakeResource("once")
    await resource.aclose()

    with pytest.raises(ControllerClosedError) as info:
        async with resource:
            pytest.fail("entered a closed resource")

    assert info.value.source == "once"


async def test_a_failed_enter_closes_the_resource() -> None:
    resource = FakeResource(enter_error=ConnectionError("down"))

    with pytest.raises(ConnectionError):
        async with resource:
            pytest.fail("entered")
    await settle()

    assert resource.calls == ["enter", "begin:cancel-pending", "wait"]
    assert resource._state == "closed"


async def test_a_cancelled_enter_closes_the_resource() -> None:
    resource = FakeResource()
    resource.enter_gate = asyncio.Event()
    entering = asyncio.create_task(resource.__aenter__())
    await resource.entered.wait()

    entering.cancel()
    with pytest.raises(asyncio.CancelledError):
        await entering
    await settle()

    assert resource._state == "closed"


class IdleResource(Resource):
    """Owns no work and needs no start-up."""

    def __init__(self) -> None:
        super().__init__(kind="idle-resource")

    def _begin_close(self, mode: CloseMode) -> None:
        pass

    def _escalate_close(self) -> None:
        pass

    async def _wait_closed(self) -> None:
        pass


async def test_entering_needs_no_start_up_work() -> None:
    recorder = EventRecorder()
    resource = IdleResource()
    resource.subscribe(recorder)

    async with resource:
        assert recorder.events == []

    assert _states(recorder) == [("running", "draining"), ("draining", "closed")]


async def test_a_close_during_a_failing_enter_keeps_its_own_mode() -> None:
    resource = FakeResource(enter_error=ConnectionError("down"))
    resource.enter_gate = asyncio.Event()
    entering = asyncio.create_task(resource.__aenter__())
    await resource.entered.wait()
    closing = asyncio.create_task(resource.aclose())
    await settle()

    resource.enter_gate.set()
    with pytest.raises(ConnectionError):
        await entering
    await closing

    assert resource.calls == ["enter", "begin:drain", "wait"]


def _use_on_a_new_loop(resource: FakeResource) -> None:
    async def use() -> None:
        resource._bind_loop()

    asyncio.run(use())


async def test_a_resource_belongs_to_the_first_loop_that_uses_it() -> None:
    resource = FakeResource("bound")
    resource._bind_loop()
    resource._bind_loop()

    with pytest.raises(RuntimeError, match="'bound' is bound to another event loop"):
        await asyncio.to_thread(_use_on_a_new_loop, resource)


async def test_aclose_binds_and_checks_the_loop() -> None:
    resource = FakeResource()
    await resource.aclose()

    with pytest.raises(RuntimeError, match="another event loop"):
        await asyncio.to_thread(lambda: asyncio.run(resource.aclose()))


async def test_subscribing_does_not_bind_a_loop() -> None:
    resource = FakeResource()
    with resource.subscribe(lambda _event: None):
        await asyncio.to_thread(_use_on_a_new_loop, resource)


async def test_state_events_carry_name_and_clock_time(clock: ManualClock) -> None:
    resource = FakeResource("timed", clock)
    seen: list[LimitfulEvent] = []
    resource.subscribe(seen.append)
    await clock.advance(7.0)

    await resource.aclose()

    assert [(event.source, event.occurred_at) for event in seen] == [("timed", 7.0)] * 2


async def test_the_clock_is_not_read_without_listeners() -> None:
    class CountingClock(ManualClock):
        reads = 0

        def now(self) -> float:
            type(self).reads += 1
            return super().now()

    resource = FakeResource(clock=CountingClock())

    await resource.aclose()

    assert CountingClock.reads == 0
