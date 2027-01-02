# pyright: reportUnnecessaryTypeIgnoreComment=true
"""`LoopThread` and the process around it: forks, exit without `close()`, and typing."""

import asyncio
import os
import subprocess
import sys
import threading
import warnings
from collections.abc import AsyncGenerator, Iterator
from concurrent.futures import Future
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import assert_type

import pytest
from _sync_bridge_helpers import (
    WAIT,
    Tracker,
    current_loop,
    current_thread,
    double,
    join,
    leaked_threads,
)

import limitful.sync
from limitful import ControllerClosedError
from limitful.sync import LoopThread


@pytest.fixture(autouse=True)
def no_leaked_threads() -> Iterator[None]:
    yield from leaked_threads()


def become_another_process(patch: pytest.MonkeyPatch) -> None:
    """What the bridge sees in a forked child: the same memory under a new pid."""
    child = os.getpid() + 1
    patch.setattr(limitful.sync, "os", SimpleNamespace(getpid=lambda: child))


def test_a_new_process_id_starts_its_own_loop_and_lifespan(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tracker = Tracker()
    bridge = LoopThread(tracker.lifespan, name="fork-bridge")
    parent_resources = bridge.resources
    parent_loop = bridge.call(current_loop)
    parent_thread = bridge.call(current_thread)

    with monkeypatch.context() as patch:
        become_another_process(patch)

        assert bridge.resources is not parent_resources
        assert bridge.call(current_loop) is not parent_loop
        child_thread = bridge.call(current_thread)
        assert child_thread is not parent_thread
        bridge.close()
        join(child_thread)

    # The child's close never touched the parent's loop.
    assert (tracker.entered, tracker.exited) == (2, 1)
    assert parent_thread.is_alive()
    assert bridge.resources is parent_resources
    assert bridge.call(double, 1) == 2
    bridge.close()
    assert (tracker.entered, tracker.exited) == (2, 2)


def test_a_bridge_closed_before_the_fork_stays_closed_in_the_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    tracker = Tracker()
    bridge = LoopThread(tracker.lifespan, name="fork-bridge")
    bridge.call(double, 1)
    bridge.close()
    become_another_process(monkeypatch)

    with pytest.raises(ControllerClosedError):
        bridge.call(double, 1)
    bridge.close()

    assert tracker.entered == 1


def test_a_child_of_a_bridge_whose_lifespan_died_starts_fresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    entries: list[int] = []

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[threading.Thread]:
        entries.append(1)
        if len(entries) > 1:
            yield threading.current_thread()
            return

        async def fail() -> None:
            raise ValueError("background")

        async with asyncio.TaskGroup() as group:
            group.create_task(fail())
            yield threading.current_thread()

    bridge = LoopThread(lifespan, name="fork-bridge")
    join(bridge.resources)
    with pytest.raises(ControllerClosedError):
        bridge.call(double, 1)

    with monkeypatch.context() as patch:
        become_another_process(patch)
        assert bridge.call(double, 1) == 2
        bridge.close()

    with pytest.raises(ExceptionGroup):
        bridge.close()
    assert len(entries) == 2


@pytest.mark.skipif(not hasattr(os, "fork"), reason="os.fork does not exist on this platform")
def test_a_forked_child_starts_its_own_loop() -> None:
    # Spelled with getattr so that type checkers on Windows accept it.
    fork = getattr(os, "fork")  # noqa: B009
    waitpid = getattr(os, "waitpid")  # noqa: B009
    bridge = LoopThread(Tracker().lifespan, name="fork-bridge")
    parent_resources = bridge.resources
    read_end, write_end = os.pipe()

    with warnings.catch_warnings():
        # Python 3.12+ warns about forking a multi-threaded process, which is the point here.
        warnings.simplefilter("ignore", DeprecationWarning)
        pid = fork()
    if pid == 0:  # pragma: no cover  # the child leaves with os._exit
        report = "child failed"
        try:
            own = bridge.resources is not parent_resources
            doubled = bridge.call(double, 21, timeout=WAIT)
            bridge.close()
            report = f"{own} {doubled}"
        except BaseException as error:
            report = repr(error)
        finally:
            os.write(write_end, report.encode())
            os._exit(0)

    os.close(write_end)
    with os.fdopen(read_end) as pipe:
        report = pipe.read()
    waitpid(pid, 0)

    assert report == "True 42"
    assert bridge.resources is parent_resources
    assert bridge.call(double, 1) == 2
    bridge.close()


def test_a_process_that_exits_without_closing_exits_quietly() -> None:
    script = """
import asyncio
from contextlib import asynccontextmanager

from limitful.sync import LoopThread


@asynccontextmanager
async def lifespan():
    try:
        yield
    finally:
        print("lifespan exited", flush=True)


async def double(number):
    return number * 2


bridge = LoopThread(lifespan)
print(bridge.call(double, 21))
bridge.submit(asyncio.sleep, 3600)  # still pending at exit: lost, as the page says
print(bridge.call(double, 1), flush=True)
"""
    done = run_script(script)

    # No atexit hook: the lifespan is not exited behind the application's back.
    assert (done.returncode, done.stdout.split(), done.stderr) == (0, ["42", "2"], "")


def test_close_registered_with_atexit_drains_at_exit() -> None:
    # Not what sync.md advises (test_sync_bridge_exit.py shows why), but people do it:
    # `close()` must still finish although Python has shut the used executor down.
    script = """
import asyncio
import atexit
from contextlib import asynccontextmanager

from limitful.sync import LoopThread


@asynccontextmanager
async def lifespan():
    stopping = asyncio.Event()
    try:
        yield stopping
    finally:
        stopping.set()
        print("lifespan exited", flush=True)


async def length(text):
    return await asyncio.to_thread(len, text)


async def finish_when_stopping(stopping):
    await stopping.wait()
    print("call finished", flush=True)


bridge = LoopThread(lifespan)
atexit.register(bridge.close)
print(bridge.call(length, "abc"), flush=True)
bridge.submit(finish_when_stopping, bridge.resources)
"""
    done = run_script(script)

    assert (done.returncode, done.stderr) == (0, "")
    assert done.stdout.split("\n")[:3] == ["3", "lifespan exited", "call finished"]


def test_the_lifespan_does_not_inherit_the_first_callers_job() -> None:
    # The lifespan is shared by every caller. New threads inherit the context on
    # Python 3.14 with this option (and by default on free-threaded builds).
    script = """
from contextlib import asynccontextmanager

from limitful import current_job
from limitful._options import JobInfo, set_current_job
from limitful.sync import LoopThread


@asynccontextmanager
async def lifespan():
    print(current_job(), flush=True)
    yield


set_current_job(JobInfo("1", "outer", "first_use", None))
with LoopThread(lifespan) as bridge:
    bridge.resources
"""
    done = run_script(script, "-X", "thread_inherit_context=1")

    assert (done.returncode, done.stdout.split(), done.stderr) == (0, ["None"], "")


def run_script(script: str, *options: str) -> "subprocess.CompletedProcess[str]":
    source = Path(limitful.__file__).parents[1]
    return subprocess.run(
        [sys.executable, "-W", "error", *options, "-c", script],
        capture_output=True,
        text=True,
        timeout=WAIT,
        env={**os.environ, "PYTHONPATH": str(source)},
    )


# Typing


async def describe(number: int, label: str) -> str:
    return f"{label}={number}"


def test_call_and_submit_are_typed_by_the_function() -> None:
    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[int]:
        yield 7

    with LoopThread(lifespan) as bridge:
        assert_type(bridge, LoopThread[int])
        assert_type(bridge.resources, int)
        value = bridge.call(describe, 1, "a", timeout=WAIT)
        assert_type(value, str)
        future = bridge.submit(describe, 2, "b")
        assert_type(future, Future[str])

        assert (bridge.resources, value, future.result(WAIT)) == (7, "a=1", "b=2")


def parse(raw: str) -> int:
    return int(raw)


def misuses(bridge: LoopThread[int]) -> None:
    """Never called: each line must be rejected by both type checkers."""
    bridge.call(describe(1, "a"))  # type: ignore[arg-type]
    bridge.call(describe, 1)  # type: ignore[arg-type]
    bridge.call(describe, "a", 1)  # type: ignore[arg-type]
    bridge.call(parse, "1")  # type: ignore[arg-type]
    bridge.call(describe, 1, "a", priority=1)  # type: ignore[call-arg]
    bridge.submit(describe, 1, "a", timeout=1.0)  # type: ignore[call-arg]
    LoopThread(bridge.resources)  # type: ignore[arg-type]
