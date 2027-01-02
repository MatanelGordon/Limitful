"""`LoopThread.call` and `submit`: values, errors, timeouts and cancellation across threads."""

import asyncio
import concurrent.futures
import inspect
import threading
import traceback
from collections.abc import AsyncGenerator, Awaitable, Iterable, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from datetime import timedelta
from functools import partial
from typing import Any

import pytest
from _sync_bridge_helpers import (
    WAIT,
    Forever,
    Tracker,
    current_loop,
    current_thread,
    double,
    join,
    leaked_threads,
    start,
    wait_for,
)

import limitful.sync
from limitful import TimedOutError
from limitful.sync import LoopThread
from limitful.testing import ManualClock, settle


@pytest.fixture(autouse=True)
def no_leaked_threads() -> Iterator[None]:
    yield from leaked_threads()


@pytest.fixture
def tracker() -> Tracker:
    return Tracker()


@pytest.fixture
def bridge(tracker: Tracker) -> Iterator[LoopThread[object]]:
    with LoopThread(tracker.lifespan, name="calls-bridge") as bridge:
        yield bridge


def test_call_runs_on_the_loop_thread_and_returns_the_value(bridge: LoopThread[object]) -> None:
    assert bridge.call(double, 21) == 42

    loop_thread = bridge.call(current_thread)
    assert loop_thread is not threading.current_thread()
    assert loop_thread.name == "calls-bridge"
    assert loop_thread.daemon


def test_keyword_arguments_are_bound_with_partial(bridge: LoopThread[object]) -> None:
    async def greet(name: str, *, punctuation: str) -> str:
        return f"hi {name}{punctuation}"

    assert bridge.call(partial(greet, punctuation="?"), "bo") == "hi bo?"


def test_an_exception_arrives_unchanged_with_its_traceback(bridge: LoopThread[object]) -> None:
    error = ValueError("boom")

    async def explode_on_the_loop() -> None:
        raise error

    with pytest.raises(ValueError) as raised:
        bridge.call(explode_on_the_loop)

    assert raised.value is error
    frames = traceback.extract_tb(raised.value.__traceback__)
    assert "explode_on_the_loop" in [frame.name for frame in frames]


def test_a_limitful_error_keeps_its_provenance(bridge: LoopThread[object]) -> None:
    error = TimedOutError("queue-wait", source="quotes", job_id="7")

    async def time_out() -> None:
        raise error

    with pytest.raises(TimedOutError) as raised:
        bridge.call(time_out, timeout=WAIT)

    # A job's own TimeoutError is not taken for the bridge's timeout.
    assert raised.value is error
    assert (raised.value.stage, raised.value.source, raised.value.job_id) == (
        "queue-wait",
        "quotes",
        "7",
    )


@pytest.mark.parametrize("kind", [KeyboardInterrupt, SystemExit, GeneratorExit])
def test_a_base_exception_reaches_the_caller_and_the_loop_survives(
    bridge: LoopThread[object], tracker: Tracker, kind: type[BaseException]
) -> None:
    error = kind()

    async def fail() -> None:
        raise error

    with pytest.raises(kind) as raised:
        bridge.call(fail)

    assert raised.value is error
    assert bridge.call(double, 1) == 2
    assert tracker.entered == 1


def test_a_cancelled_error_the_function_raises_is_the_callers(
    bridge: LoopThread[object],
) -> None:
    error = asyncio.CancelledError("inner")

    async def cancel_itself() -> None:
        raise error

    with pytest.raises(asyncio.CancelledError) as raised:
        bridge.call(cancel_itself)

    assert raised.value is error
    assert bridge.call(double, 1) == 2


def test_many_threads_share_the_loop_and_each_gets_its_own_answer(
    bridge: LoopThread[object], tracker: Tracker
) -> None:
    barrier = threading.Barrier(16)
    results: dict[int, list[int]] = {}

    def work(worker: int) -> None:
        barrier.wait(WAIT)
        results[worker] = [bridge.call(double, worker * 100 + step) for step in range(25)]

    threads = [start(partial(work, worker)) for worker in range(16)]
    for thread in threads:
        join(thread)

    assert results == {w: [(w * 100 + s) * 2 for s in range(25)] for w in range(16)}
    assert tracker.entered == 1


# Timeouts


def test_a_timeout_cancels_the_running_coroutine(
    bridge: LoopThread[object], monkeypatch: pytest.MonkeyPatch
) -> None:
    job = Forever()
    bridge.call(double, 1)  # started, so the only wait left is the call's own
    real_wait = concurrent.futures.wait

    def wait_once_running(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        wait_for(job.started)
        return real_wait(fs, timeout)

    monkeypatch.setattr(limitful.sync, "wait", wait_once_running)

    with pytest.raises(TimeoutError, match="cancelled") as raised:
        bridge.call(job, timeout=0.001)

    assert type(raised.value) is TimeoutError
    wait_for(job.cancelled)


@pytest.mark.parametrize("timeout", [0.01, timedelta(milliseconds=10)])
def test_a_timeout_takes_seconds_or_a_timedelta(
    bridge: LoopThread[object], timeout: float | timedelta
) -> None:
    bridge.call(double, 1)  # started, so the timeout is spent on the call alone

    with pytest.raises(TimeoutError, match="0.01s and was cancelled"):
        bridge.call(Forever(), timeout=timeout)

    assert bridge.call(double, 1) == 2


def test_a_result_that_lands_as_the_timeout_expires_is_returned(
    bridge: LoopThread[object], monkeypatch: pytest.MonkeyPatch
) -> None:
    bridge.call(double, 1)
    real_wait = concurrent.futures.wait

    def expire_after_the_result(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        real_wait(fs, WAIT)
        return set[Future[Any]](), set(fs)

    monkeypatch.setattr(limitful.sync, "wait", expire_after_the_result)

    assert bridge.call(double, 4, timeout=1.0) == 8


def test_an_interrupted_caller_cancels_its_call(
    bridge: LoopThread[object], monkeypatch: pytest.MonkeyPatch
) -> None:
    job = Forever()
    bridge.call(double, 1)

    def interrupted(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        wait_for(job.started)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(limitful.sync, "wait", interrupted)
        with pytest.raises(KeyboardInterrupt):
            bridge.call(job)

    wait_for(job.cancelled)


def test_a_timeout_longer_than_a_thread_can_wait_is_accepted(
    bridge: LoopThread[object],
) -> None:
    assert bridge.call(double, 2, timeout=1e300) == 4


@pytest.mark.parametrize(
    ("timeout", "error"),
    [(0, ValueError), (-1.0, ValueError), (float("inf"), ValueError), ("5", TypeError)],
)
def test_an_invalid_timeout_is_refused_before_anything_starts(
    tracker: Tracker, timeout: Any, error: type[Exception]
) -> None:
    bridge = LoopThread(tracker.lifespan, name="calls-bridge")

    with pytest.raises(error, match="timeout"):
        bridge.call(double, 1, timeout=timeout)

    assert tracker.entered == 0


# submit


def test_submit_returns_a_concurrent_future(bridge: LoopThread[object]) -> None:
    future = bridge.submit(double, 5)

    assert isinstance(future, Future)
    assert future.result(WAIT) == 10


def test_submit_sets_the_exception_on_the_future(bridge: LoopThread[object]) -> None:
    error = LookupError("missing")

    async def fail() -> None:
        raise error

    assert bridge.submit(fail).exception(WAIT) is error


def test_submit_does_not_block_the_caller(bridge: LoopThread[object]) -> None:
    loop = bridge.call(current_loop)
    release = asyncio.Event()

    future = bridge.submit(release.wait)
    assert not future.done()
    loop.call_soon_threadsafe(release.set)

    assert future.result(WAIT) is True


def test_a_manual_clock_is_driven_through_the_bridge(bridge: LoopThread[object]) -> None:
    # sync.md § Testing: once `advance` is back, every consequence of the step has happened.
    clock = ManualClock()
    future = bridge.submit(clock.sleep_until, 2.0)
    bridge.call(settle)

    bridge.call(clock.advance, 1.999)
    assert not future.done()
    bridge.call(clock.advance, 0.001)

    assert future.result(timeout=0) is None


def test_cancelling_the_future_cancels_the_running_call(bridge: LoopThread[object]) -> None:
    job = Forever()
    future = bridge.submit(job)
    wait_for(job.started)

    assert future.cancel()

    wait_for(job.cancelled)
    # `wait` and `as_completed` learn of it too, once the call has really ended.
    assert concurrent.futures.wait([future], WAIT).done == {future}
    with pytest.raises(concurrent.futures.CancelledError):
        future.result(0)


def test_a_call_cancelled_before_it_starts_never_runs(bridge: LoopThread[object]) -> None:
    blocked, release = threading.Event(), threading.Event()
    ran: list[bool] = []

    async def block_the_loop() -> None:
        blocked.set()
        release.wait(WAIT)

    async def record() -> None:
        ran.append(True)

    blocker = bridge.submit(block_the_loop)
    wait_for(blocked)
    cancelled = bridge.submit(record)
    assert cancelled.cancel()
    release.set()
    blocker.result(WAIT)
    bridge.call(double, 1)  # everything queued before this call has had its turn

    assert ran == []
    assert concurrent.futures.wait([cancelled], WAIT).done == {cancelled}


def test_an_error_after_the_caller_gave_up_reaches_the_loops_handler() -> None:
    reported: list[dict[str, Any]] = []
    seen = threading.Event()
    started = threading.Event()
    error = RuntimeError("cleanup failed")

    def handle(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        reported.append(context)
        seen.set()

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        asyncio.get_running_loop().set_exception_handler(handle)
        yield

    async def fail_while_cancelled() -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise error

    with LoopThread(lifespan, name="calls-bridge") as bridge:
        future = bridge.submit(fail_while_cancelled)
        wait_for(started)
        future.cancel()
        wait_for(seen)

    assert [context["exception"] for context in reported] == [error]


# Misuse


def test_a_coroutine_object_is_refused_and_closed(tracker: Tracker) -> None:
    bridge = LoopThread(tracker.lifespan, name="calls-bridge")
    for method in (bridge.call, bridge.submit):
        coroutine = double(1)

        with pytest.raises(TypeError, match=r"bridge\.\w+\(fetch, user_id\)"):
            method(coroutine)  # type: ignore[arg-type]  # the misuse under test

        assert (
            inspect.getcoroutinestate(coroutine) == inspect.CORO_CLOSED
        )  # closed, so nothing warns that it never ran
    assert tracker.entered == 0


def test_something_that_is_not_callable_is_refused(tracker: Tracker) -> None:
    bridge = LoopThread(tracker.lifespan, name="calls-bridge")

    with pytest.raises(TypeError, match="function"):
        bridge.call(42)  # type: ignore[arg-type]  # the misuse under test
    with pytest.raises(TypeError, match="function"):
        bridge.submit("fetch")  # type: ignore[arg-type]  # the misuse under test

    assert tracker.entered == 0


def test_call_from_the_loop_thread_fails_fast(bridge: LoopThread[object]) -> None:
    async def nested() -> int:
        return bridge.call(double, 1)

    with pytest.raises(RuntimeError, match="await"):
        bridge.call(nested, timeout=WAIT)

    assert bridge.call(double, 2) == 4


def test_call_from_a_callback_on_the_loop_fails_fast(bridge: LoopThread[object]) -> None:
    loop = bridge.call(current_loop)
    failures: list[RuntimeError] = []
    done = threading.Event()

    def callback() -> None:
        try:
            bridge.call(double, 1)
        except RuntimeError as error:
            failures.append(error)
        done.set()

    loop.call_soon_threadsafe(callback)
    wait_for(done)

    assert len(failures) == 1


def test_submit_from_the_loop_thread_is_allowed(bridge: LoopThread[object]) -> None:
    async def fan_out() -> Future[int]:
        return bridge.submit(double, 3)

    assert bridge.call(fan_out).result(WAIT) == 6


def test_a_blocking_thread_started_by_a_job_may_call_back(bridge: LoopThread[object]) -> None:
    def blocking() -> Awaitable[int]:
        return asyncio.to_thread(bridge.call, double, 8)

    assert bridge.call(blocking, timeout=WAIT) == 16
