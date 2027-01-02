"""`LoopThread.close()`: the order of shutdown, and what pending calls get."""

import asyncio
import concurrent.futures
import contextlib
import gc
import sys
import threading
from collections.abc import AsyncGenerator, Callable, Iterable, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from typing import Any

import pytest
from _sync_bridge_helpers import (
    WAIT,
    Forever,
    Gate,
    Tracker,
    current_loop,
    current_thread,
    double,
    gate_lifespan,
    join,
    leaked_threads,
    new_event,
    start,
    threads_named,
    wait_for,
)

import limitful.sync
from limitful import ControllerClosedError, JobCancelledError
from limitful.sync import LoopThread

NAME = "close-bridge"


@pytest.fixture(autouse=True)
def no_leaked_threads() -> Iterator[None]:
    yield from leaked_threads()


def outcome_of(action: Callable[[], object], results: list[object]) -> Callable[[], None]:
    def run() -> None:
        try:
            results.append(action())
        except BaseException as error:
            results.append(error)

    return run


def count_waiters(monkeypatch: pytest.MonkeyPatch) -> threading.Semaphore:
    """Release once for each thread that starts waiting inside the bridge."""
    arrived = threading.Semaphore(0)
    real_wait = concurrent.futures.wait

    def counting_wait(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        arrived.release()
        return real_wait(fs, timeout)

    monkeypatch.setattr(limitful.sync, "wait", counting_wait)
    return arrived


# close()


def test_close_exits_the_lifespan_on_the_loop_before_the_thread_ends() -> None:
    alive_at_exit: list[bool] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[threading.Thread]:
        thread = threading.current_thread()
        try:
            yield thread
        finally:
            alive_at_exit.append(threading.current_thread() is thread and thread.is_alive())

    bridge = LoopThread(lifespan, name=NAME)
    loop_thread = bridge.resources
    loop = bridge.call(current_loop)

    bridge.close()

    assert alive_at_exit == [True]
    assert not loop_thread.is_alive()
    assert loop.is_closed()


def test_close_is_idempotent_and_safe_from_any_thread() -> None:
    tracker = Tracker()
    bridge = LoopThread(tracker.lifespan, name=NAME)
    bridge.call(double, 1)
    barrier = threading.Barrier(8)
    results: list[object] = []

    def close() -> None:
        barrier.wait(WAIT)
        bridge.close()

    threads = [start(outcome_of(close, results)) for _ in range(8)]
    for thread in threads:
        join(thread)
    bridge.close()

    assert results == [None] * 8
    assert (tracker.entered, tracker.exited) == (1, 1)
    assert tracker.exited_on == tracker.entered_on


def test_close_before_first_use_starts_nothing_and_closes() -> None:
    tracker = Tracker()
    bridge = LoopThread(tracker.lifespan, name=NAME)

    bridge.close()

    assert tracker.entered == 0
    assert threads_named(NAME) == []


@pytest.mark.parametrize("used", [False, True], ids=["unused", "used"])
def test_a_closed_bridge_refuses_work(used: bool) -> None:
    tracker = Tracker()
    bridge = LoopThread(tracker.lifespan, name=NAME)
    if used:
        bridge.call(double, 1)
    bridge.close()

    def enter() -> None:
        with bridge:
            pass

    uses: list[Callable[[], object]] = [
        lambda: bridge.resources,
        lambda: bridge.call(double, 1),
        lambda: bridge.submit(double, 1),
        enter,
    ]
    for use in uses:
        with pytest.raises(ControllerClosedError) as raised:
            use()
        assert raised.value.source == NAME
    assert tracker.entered == int(used)


def test_the_with_block_closes_even_when_its_body_raises() -> None:
    tracker = Tracker()

    with pytest.raises(KeyError), LoopThread(tracker.lifespan, name=NAME) as bridge:
        bridge.call(double, 1)
        raise KeyError("body")

    assert tracker.exited == 1
    assert threads_named(NAME) == []


def test_close_drains_what_the_lifespan_entered_and_refuses_new_calls() -> None:
    bridge: LoopThread[Gate] = LoopThread(gate_lifespan, name=NAME)
    gate = bridge.resources
    loop = bridge.call(current_loop)
    release = bridge.call(new_event)

    async def read_resources() -> Gate:
        return bridge.resources  # a draining job can still reach its clients

    running = bridge.submit(gate.run, release.wait)
    queued = bridge.submit(gate.run, read_resources)
    closer = start(bridge.close)
    wait_for(gate.draining)

    with pytest.raises(ControllerClosedError):
        bridge.call(double, 1)
    with pytest.raises(ControllerClosedError):
        bridge.submit(double, 1)
    with pytest.raises(ControllerClosedError):
        _ = bridge.resources
    assert closer.is_alive()
    assert not running.done() and not queued.done()

    loop.call_soon_threadsafe(release.set)
    join(closer)

    assert running.result(0) is True
    assert queued.result(0) is gate


def test_a_call_that_ends_as_the_lifespan_exits_keeps_its_result() -> None:
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[asyncio.Event]:
        stopping = asyncio.Event()
        try:
            yield stopping
        finally:
            stopping.set()

    bridge = LoopThread(lifespan, name=NAME)
    future = bridge.submit(bridge.resources.wait)

    bridge.close()

    assert future.result(0) is True


def test_a_call_still_running_after_the_lifespan_exited_is_cancelled() -> None:
    submitted, called = Forever(), Forever()
    results: list[object] = []
    bridge = LoopThread(Tracker().lifespan, name=NAME)
    future = bridge.submit(submitted)
    caller = start(outcome_of(lambda: bridge.call(called), results))
    wait_for(submitted.started)
    wait_for(called.started)

    bridge.close()
    join(caller)

    assert submitted.cancelled.is_set() and called.cancelled.is_set()
    errors = [future.exception(0), *results]
    for error in errors:
        assert isinstance(error, JobCancelledError)
        assert (error.stage, error.source) == ("executing", NAME)


def test_an_exit_that_fails_is_raised_by_every_close() -> None:
    error = OSError("flush failed")

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        yield
        raise error

    bridge = LoopThread(lifespan, name=NAME)
    bridge.call(double, 1)

    for _ in range(2):
        with pytest.raises(OSError) as raised:
            bridge.close()
        assert raised.value is error
    assert threads_named(NAME) == []
    with pytest.raises(ControllerClosedError):
        bridge.call(double, 1)


def test_a_limitful_error_shared_by_several_callers_is_copied_for_each() -> None:
    error = ControllerClosedError(source="inner")

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        yield
        raise error

    bridge = LoopThread(lifespan, name=NAME)
    bridge.call(double, 1)
    raised: list[ControllerClosedError] = []
    for _ in range(2):
        with pytest.raises(ControllerClosedError) as failure:
            bridge.close()
        raised.append(failure.value)

    # An outer controller marks the instance it receives, so nobody shares one.
    assert raised[0] is not raised[1]
    assert error not in raised
    assert [one.source for one in raised] == ["inner", "inner"]
    assert raised[0].__traceback__ is not None


@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager task factories are 3.12+")
def test_a_loop_with_eager_tasks_behaves_the_same() -> None:
    # A lifespan may install one; a call then runs before `create_task` returns.
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[Gate]:
        factory = getattr(asyncio, "eager_task_factory")  # noqa: B009  # absent on 3.11
        asyncio.get_running_loop().set_task_factory(factory)
        async with Gate() as gate:
            yield gate

    forever = Forever()
    bridge = LoopThread(lifespan, name=NAME)
    gate = bridge.resources
    loop = bridge.call(current_loop)
    release = bridge.call(new_event)

    assert bridge.call(double, 2, timeout=WAIT) == 4  # ends inside `create_task`
    abandoned = bridge.submit(forever)
    wait_for(forever.started)
    assert abandoned.cancel()
    wait_for(forever.cancelled)
    running = bridge.submit(gate.run, release.wait)
    queued = bridge.submit(gate.run, double, 3)
    closer = start(bridge.close)
    wait_for(gate.draining)
    loop.call_soon_threadsafe(release.set)
    join(closer)

    assert (running.result(0), queued.result(0)) == (True, 6)


def test_a_lifespan_that_dies_while_running_closes_the_bridge() -> None:
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[asyncio.Event]:
        fail = asyncio.Event()

        async def watchdog() -> None:
            await fail.wait()
            raise ValueError("watchdog")

        async with asyncio.TaskGroup() as group:
            group.create_task(watchdog())
            yield fail

    async def trip(event: asyncio.Event) -> None:
        event.set()

    bridge = LoopThread(lifespan, name=NAME)
    fail = bridge.resources
    loop_thread = bridge.call(current_thread)
    pending = bridge.submit(Forever())
    bridge.submit(trip, fail)

    assert isinstance(pending.exception(WAIT), JobCancelledError)
    join(loop_thread)
    with pytest.raises(ControllerClosedError) as raised:
        bridge.call(double, 1)
    assert isinstance(raised.value.__cause__, ExceptionGroup)
    with pytest.raises(ExceptionGroup):
        bridge.close()


def test_a_job_that_stops_the_loop_leaves_no_caller_hanging() -> None:
    async def stop_the_loop() -> None:
        asyncio.get_running_loop().stop()
        await asyncio.Event().wait()

    bridge = LoopThread(Tracker().lifespan, name=NAME)

    with pytest.raises(JobCancelledError):
        bridge.call(stop_the_loop, timeout=WAIT)
    with pytest.raises(RuntimeError, match="stopped"):
        bridge.close()


def test_close_during_the_start_cancels_it(monkeypatch: pytest.MonkeyPatch) -> None:
    arrived = count_waiters(monkeypatch)
    entering, cancelled = threading.Event(), threading.Event()
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        entering.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise
        yield

    bridge = LoopThread(lifespan, name=NAME)
    callers = [start(outcome_of(lambda: bridge.call(double, 1), results)) for _ in range(2)]
    wait_for(entering)
    for _ in callers:
        assert arrived.acquire(timeout=WAIT)

    bridge.close()
    for caller in callers:
        join(caller)

    assert cancelled.is_set()
    assert [type(result) for result in results] == [ControllerClosedError] * 2
    # One instance each: an outer controller may mark the one it receives.
    assert results[0] is not results[1]


def test_a_start_that_outlives_the_cancel_is_exited_at_once() -> None:
    entering = threading.Event()
    tracker = Tracker()

    @asynccontextmanager
    async def stubborn() -> AsyncGenerator[object]:
        entering.set()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        async with tracker.lifespan() as value:
            yield value

    results: list[object] = []
    bridge = LoopThread(stubborn, name=NAME)
    caller = start(outcome_of(lambda: bridge.resources, results))
    wait_for(entering)

    bridge.close()
    join(caller)

    assert (tracker.entered, tracker.exited) == (1, 1)
    assert isinstance(results[0], ControllerClosedError)


def test_close_before_the_loop_thread_got_going_enters_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arrived = count_waiters(monkeypatch)
    holding, go = threading.Event(), threading.Event()
    tracker = Tracker()
    results: list[object] = []
    run_loop = LoopThread._run_loop

    def held(self: LoopThread[object], process: Any, run: Any) -> None:
        join_thread = run.thread.join

        def release_then_join(timeout: float | None = None) -> None:
            go.set()  # `close()` has made its request by the time it joins
            join_thread(timeout)

        monkeypatch.setattr(run.thread, "join", release_then_join)
        holding.set()
        wait_for(go)
        run_loop(self, process, run)

    monkeypatch.setattr(LoopThread, "_run_loop", held)
    bridge = LoopThread(tracker.lifespan, name=NAME)
    caller = start(outcome_of(lambda: bridge.resources, results))
    wait_for(holding)
    assert arrived.acquire(timeout=WAIT)

    bridge.close()
    join(caller)

    assert tracker.entered == 0
    assert isinstance(results[0], ControllerClosedError)


def test_a_close_between_the_start_and_the_hand_off_refuses_the_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = threading.Event()
    ran: list[bool] = []
    real_wait = concurrent.futures.wait

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        await asyncio.to_thread(release.wait, WAIT)
        yield

    async def record() -> None:
        ran.append(True)

    bridge = LoopThread(lifespan, name=NAME)

    def close_once_started(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        release.set()
        done = real_wait(fs, timeout)
        bridge.close()
        return done

    monkeypatch.setattr(limitful.sync, "wait", close_once_started)

    with pytest.raises(ControllerClosedError):
        bridge.submit(record)

    assert ran == []


def test_a_loop_that_cannot_be_torn_down_leaves_no_caller_hanging() -> None:
    async def stop_the_loop_twice() -> None:
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, _context: None)  # it will report lost tasks
        loop.stop()
        try:
            await asyncio.Event().wait()
        finally:
            loop.stop()  # again, while the loop is cancelling what was left

    bridge = LoopThread(Gate, name=NAME)  # not a generator: nothing is left to finalize
    pending = bridge.submit(Forever())
    bridge.submit(stop_the_loop_twice)

    assert isinstance(pending.exception(WAIT), JobCancelledError)
    with pytest.raises(RuntimeError, match="stopped"):
        bridge.close()
    gc.collect()  # whatever the dead loop left behind is finalized inside this test


def test_close_from_the_loop_thread_is_refused_and_the_bridge_stays_open() -> None:
    bridge = LoopThread(Tracker().lifespan, name=NAME)

    async def close_from_inside() -> None:
        bridge.close()

    with pytest.raises(RuntimeError, match="thread"):
        bridge.call(close_from_inside, timeout=WAIT)

    assert bridge.call(double, 1) == 2
    bridge.close()


def test_an_error_from_an_interrupted_start_is_raised_by_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arrived = count_waiters(monkeypatch)
    entering = threading.Event()
    error = OSError("half-open connection would not close")
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        entering.set()
        try:
            await asyncio.Event().wait()
        finally:
            if entering.is_set():
                raise error
        yield

    bridge = LoopThread(lifespan, name=NAME)
    caller = start(outcome_of(lambda: bridge.resources, results))
    wait_for(entering)
    assert arrived.acquire(timeout=WAIT)

    for _ in range(2):
        with pytest.raises(OSError) as raised:
            bridge.close()
        assert raised.value is error
    join(caller)

    assert results == [error]


def test_an_exit_after_an_interrupted_start_may_not_wait_for_itself() -> None:
    entering = threading.Event()
    seen: list[BaseException] = []
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        entering.set()
        with contextlib.suppress(asyncio.CancelledError):
            await asyncio.Event().wait()
        try:
            yield
        finally:
            try:
                _ = bridge.resources
            except ControllerClosedError as error:
                seen.append(error)

    bridge: LoopThread[None] = LoopThread(lifespan, name=NAME)
    caller = start(outcome_of(lambda: bridge.resources, results))
    wait_for(entering)

    closer = start(bridge.close)
    join(closer)
    join(caller)

    assert len(seen) == 1
