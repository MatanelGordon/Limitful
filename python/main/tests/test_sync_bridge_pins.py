"""Behavior of the bridge that the page leaves open: threads, context, slots and forks."""

import asyncio
import concurrent.futures
import os
import threading
import warnings
from collections.abc import AsyncGenerator, Callable, Iterable, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from contextvars import ContextVar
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
    new_event,
    start,
    wait_for,
)

import limitful.sync
from limitful import ControllerClosedError, RateController
from limitful.sync import LoopThread
from limitful.testing import settle

NAME = "pins-bridge"

needs_fork = pytest.mark.skipif(
    not hasattr(os, "fork"), reason="os.fork does not exist on this platform"
)


@pytest.fixture(autouse=True)
def no_leaked_threads() -> Iterator[None]:
    yield from leaked_threads()


@pytest.fixture
def bridge() -> Iterator[LoopThread[object]]:
    with LoopThread(Tracker().lifespan, name=NAME) as bridge:
        yield bridge


# Which thread an outcome is delivered on


@pytest.mark.parametrize("fails", [False, True], ids=["result", "error"])
def test_a_submitted_calls_callbacks_run_on_the_loop_thread(
    bridge: LoopThread[object], fails: bool
) -> None:
    loop_thread = bridge.call(current_thread)
    release = bridge.call(new_event)
    seen: list[threading.Thread] = []
    delivered = threading.Event()

    async def job() -> None:
        await release.wait()
        if fails:
            raise KeyError("job")

    def record(_future: Future[None]) -> None:
        seen.append(threading.current_thread())
        delivered.set()

    future = bridge.submit(job)
    future.add_done_callback(record)
    bridge.call(current_loop).call_soon_threadsafe(release.set)
    wait_for(delivered)

    assert seen == [loop_thread]
    assert isinstance(future.exception(0), KeyError) is fails


# The context


_TENANT: ContextVar[str] = ContextVar("tenant", default="nobody")


async def read_tenant() -> str:
    return _TENANT.get()


def test_the_callers_context_variables_reach_the_call(bridge: LoopThread[object]) -> None:
    bridge.call(double, 1)  # the loop thread exists before the variable is set
    seen: list[str] = []

    def caller() -> None:
        _TENANT.set("acme")
        seen.append(bridge.call(read_tenant))
        seen.append(bridge.submit(read_tenant).result(WAIT))

    join(start(caller))
    seen.append(bridge.call(read_tenant))

    assert seen == ["acme", "acme", "nobody"]


# A first use through submit


def test_submit_blocks_on_first_use_until_the_lifespan_is_entered() -> None:
    entering, release = threading.Event(), threading.Event()
    futures: list[Future[int]] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        entering.set()
        await asyncio.to_thread(release.wait, WAIT)
        yield

    with LoopThread(lifespan, name=NAME) as bridge:
        caller = start(lambda: futures.append(bridge.submit(double, 2)))
        wait_for(entering)
        # `submit` cannot have returned: nothing has released the entry.
        assert futures == [] and caller.is_alive()

        release.set()
        join(caller)

        assert futures[0].result(WAIT) == 4


# A timeout frees what the call held


def expire_once_settled(monkeypatch: pytest.MonkeyPatch, loop: asyncio.AbstractEventLoop) -> None:
    """Make `call`'s wait expire only after the loop has taken the call in."""
    real_wait = concurrent.futures.wait

    def wait(fs: Iterable[Future[Any]], timeout: float | None = None) -> object:
        asyncio.run_coroutine_threadsafe(settle(), loop).result(WAIT)
        return real_wait(fs, timeout)

    monkeypatch.setattr(limitful.sync, "wait", wait)


@asynccontextmanager
async def one_slot() -> AsyncGenerator[RateController]:
    async with RateController(1, max_queued=1, name="one") as rates:
        yield rates


def test_a_timed_out_running_call_frees_its_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    job = Forever()
    with LoopThread(one_slot, name=NAME) as bridge:
        rates = bridge.resources
        with monkeypatch.context() as patch:
            expire_once_settled(patch, bridge.call(current_loop))
            with pytest.raises(TimeoutError):
                bridge.call(rates.run, job, timeout=0.001)

        wait_for(job.cancelled)
        assert bridge.call(rates.run, double, 2, timeout=WAIT) == 4


def test_a_timed_out_queued_call_leaves_the_queue_and_never_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ran: list[str] = []

    async def record(name: str) -> None:
        ran.append(name)

    with LoopThread(one_slot, name=NAME) as bridge:
        rates = bridge.resources
        loop = bridge.call(current_loop)
        release = bridge.call(new_event)
        holding = bridge.submit(rates.run, release.wait)
        with monkeypatch.context() as patch:
            expire_once_settled(patch, loop)
            with pytest.raises(TimeoutError):
                bridge.call(rates.run, record, "timed out", timeout=0.001)

        # The one place in the queue is free again: this would be refused otherwise.
        queued = bridge.submit(rates.run, record, "next")
        loop.call_soon_threadsafe(release.set)
        queued.result(WAIT)

        assert holding.result(WAIT) is True
        assert ran == ["next"]


# Forks, for real


def in_a_forked_child(report: Callable[[], str]) -> str:
    """Run `report` in a forked child and return what it said."""
    # Spelled with getattr so that type checkers on Windows accept it.
    fork = getattr(os, "fork")  # noqa: B009
    waitpid = getattr(os, "waitpid")  # noqa: B009
    read_end, write_end = os.pipe()
    with warnings.catch_warnings():
        # Python 3.12+ warns about forking a multi-threaded process, which is the point here.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = fork()
    if pid == 0:  # pragma: no cover  # the child leaves with os._exit
        said = "child failed"
        try:
            said = report()
        except BaseException as error:
            said = repr(error)
        finally:
            os.write(write_end, said.encode())
            os._exit(0)
    os.close(write_end)
    with os.fdopen(read_end) as pipe:
        said = pipe.read()
    waitpid(pid, 0)
    return said


@needs_fork
def test_a_bridge_closed_before_a_real_fork_is_closed_in_the_child() -> None:
    bridge = LoopThread(Tracker().lifespan, name=NAME)
    bridge.call(double, 1)
    bridge.close()

    def child() -> str:
        try:
            bridge.call(double, 1, timeout=WAIT)
        except ControllerClosedError:
            return "closed"
        return "open"

    assert in_a_forked_child(child) == "closed"


@needs_fork
def test_a_fork_during_a_start_leaves_the_child_a_working_bridge() -> None:
    parent = os.getpid()
    entering, release = threading.Event(), threading.Event()

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[None]:
        if os.getpid() == parent:
            entering.set()
            await asyncio.to_thread(release.wait, WAIT)
        yield

    bridge = LoopThread(lifespan, name=NAME)
    results: list[int] = []
    caller = start(lambda: results.append(bridge.call(double, 1)))
    wait_for(entering)

    def child() -> str:
        doubled = bridge.call(double, 21, timeout=WAIT)
        bridge.close()
        return str(doubled)

    try:
        assert in_a_forked_child(child) == "42"
    finally:
        release.set()
        join(caller)
        bridge.close()
    assert results == [2]
