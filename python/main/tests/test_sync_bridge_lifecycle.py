"""`LoopThread` lifecycle: the lazy start, a failed start, and `close()`."""

import asyncio
import concurrent.futures
import threading
from collections.abc import AsyncGenerator, Callable, Iterable, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from typing import Any, assert_type

import pytest
from _sync_bridge_helpers import (
    WAIT,
    Gate,
    Tracker,
    double,
    join,
    leaked_threads,
    start,
    threads_named,
    wait_for,
)

import limitful.sync
from limitful import ControllerClosedError
from limitful.sync import LoopThread

NAME = "lifecycle-bridge"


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


# Nothing before first use


def test_construction_and_entering_start_nothing() -> None:
    tracker = Tracker()
    before = threading.active_count()

    with LoopThread(tracker.lifespan, name=NAME):
        assert threading.active_count() == before
        assert tracker.entered == 0

    assert (tracker.entered, tracker.exited) == (0, 0)


@pytest.mark.parametrize(
    "use",
    [
        lambda bridge: bridge.resources,
        lambda bridge: bridge.call(double, 1),
        lambda bridge: bridge.submit(double, 1).result(WAIT),
    ],
    ids=["resources", "call", "submit"],
)
def test_any_first_use_starts_one_loop_thread(use: Callable[[LoopThread[object]], object]) -> None:
    tracker = Tracker()

    with LoopThread(tracker.lifespan, name=NAME) as bridge:
        use(bridge)
        use(bridge)

        assert len(threads_named(NAME)) == 1
        assert tracker.entered_on == threads_named(NAME)
        assert tracker.exited == 0


def test_resources_are_what_the_lifespan_yielded() -> None:
    value = object()

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[object]:
        yield value

    with LoopThread(lifespan) as bridge:
        assert bridge.resources is value
        assert [thread.name for thread in threading.enumerate()].count("limitful-loop") == 1


def test_a_thundering_herd_enters_the_lifespan_once(monkeypatch: pytest.MonkeyPatch) -> None:
    callers = 32
    arrived = count_waiters(monkeypatch)
    release = threading.Event()
    entries: list[object] = []
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[object]:
        entries.append(object())
        await asyncio.to_thread(release.wait, WAIT)
        yield entries[-1]

    with LoopThread(lifespan, name=NAME) as bridge:
        threads = [start(outcome_of(lambda: bridge.resources, results)) for _ in range(callers)]
        for _ in range(callers):
            assert arrived.acquire(timeout=WAIT)
        release.set()
        for thread in threads:
            join(thread)

        assert len(entries) == 1
        assert results == entries * callers
        assert len(threads_named(NAME)) == 1


# A start that fails


def test_a_failed_entry_raises_in_the_caller_and_the_next_use_tries_again() -> None:
    error = ConnectionError("no backend yet")
    attempts: list[int] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[str]:
        attempts.append(1)
        if len(attempts) == 1:
            raise error
        yield "connected"

    with LoopThread(lifespan, name=NAME) as bridge:
        with pytest.raises(ConnectionError) as raised:
            bridge.call(double, 1)

        assert raised.value is error
        assert threads_named(NAME) == []
        assert bridge.resources == "connected"
        assert bridge.call(double, 1) == 2
        assert len(attempts) == 2


def test_every_caller_of_one_failed_attempt_gets_its_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arrived = count_waiters(monkeypatch)
    release = threading.Event()
    error = ConnectionError("refused")
    attempts: list[int] = []
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        attempts.append(1)
        await asyncio.to_thread(release.wait, WAIT)
        if attempts:
            raise error
        yield

    with LoopThread(lifespan, name=NAME) as bridge:
        threads = [start(outcome_of(lambda: bridge.resources, results)) for _ in range(8)]
        for _ in range(8):
            assert arrived.acquire(timeout=WAIT)
        release.set()
        for thread in threads:
            join(thread)

    assert results == [error] * 8
    assert len(attempts) == 1


def test_a_factory_that_raises_fails_the_call() -> None:
    def lifespan() -> Any:
        raise KeyError("config")

    with LoopThread(lifespan, name=NAME) as bridge, pytest.raises(KeyError):
        bridge.submit(double, 1)


def test_a_lifespan_that_calls_its_own_bridge_fails_instead_of_hanging() -> None:
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[object]:
        yield bridge.resources

    bridge: LoopThread[object] = LoopThread(lifespan, name=NAME)

    with pytest.raises(RuntimeError, match="lifespan"):
        bridge.call(double, 1, timeout=WAIT)
    bridge.close()


def test_a_call_timeout_also_bounds_the_start_without_stopping_it() -> None:
    release = threading.Event()
    entries: list[int] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        entries.append(1)
        await asyncio.to_thread(release.wait, WAIT)
        yield

    with LoopThread(lifespan, name=NAME) as bridge:
        with pytest.raises(TimeoutError, match="start"):
            bridge.call(double, 1, timeout=0.01)
        release.set()

        assert bridge.call(double, 1, timeout=WAIT) == 2
        assert len(entries) == 1


def test_each_caller_of_a_failed_start_gets_its_own_limitful_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    arrived = count_waiters(monkeypatch)
    release = threading.Event()
    error = ControllerClosedError(source="inner")
    results: list[object] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        await asyncio.to_thread(release.wait, WAIT)
        if release.is_set():
            raise error
        yield

    with LoopThread(lifespan, name=NAME) as bridge:
        threads = [start(outcome_of(lambda: bridge.resources, results)) for _ in range(2)]
        for _ in threads:
            assert arrived.acquire(timeout=WAIT)
        release.set()
        for thread in threads:
            join(thread)

    first, second = results
    assert isinstance(first, ControllerClosedError) and isinstance(second, ControllerClosedError)
    assert first is not second
    assert (first.source, second.source) == ("inner", "inner")


def test_a_start_nobody_waited_for_still_reports_its_failure() -> None:
    release, seen = threading.Event(), threading.Event()
    reported: list[dict[str, Any]] = []
    error = ConnectionError("refused")

    def handle(loop: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
        reported.append(context)
        seen.set()

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        asyncio.get_running_loop().set_exception_handler(handle)
        await asyncio.to_thread(release.wait, WAIT)
        if not seen.is_set():
            raise error
        yield

    with LoopThread(lifespan, name=NAME) as bridge:
        with pytest.raises(TimeoutError):
            bridge.call(double, 1, timeout=0.01)
        (loop_thread,) = threads_named(NAME)
        release.set()
        wait_for(seen)
        join(loop_thread)

    assert [context["exception"] for context in reported] == [error]


# Construction


def test_an_async_context_manager_class_is_a_lifespan_factory() -> None:
    with LoopThread(Gate, name=NAME) as bridge:
        assert_type(bridge, LoopThread[Gate])
        assert bridge.call(bridge.resources.run, double, 4) == 8


def test_the_lifespan_must_be_a_factory_not_a_context_manager() -> None:
    tracker = Tracker()

    with pytest.raises(TypeError, match="lifespan"):
        LoopThread(tracker.lifespan())  # type: ignore[arg-type]  # the misuse under test
    with pytest.raises(TypeError, match="lifespan"):
        LoopThread(42)  # type: ignore[arg-type]  # the misuse under test


@pytest.mark.parametrize(("name", "error"), [("", ValueError), (7, TypeError)])
def test_the_name_must_be_a_non_empty_string(name: Any, error: type[Exception]) -> None:
    with pytest.raises(error, match="name"):
        LoopThread(Tracker().lifespan, name=name)
