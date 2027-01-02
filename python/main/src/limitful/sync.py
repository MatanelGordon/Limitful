"""`limitful.sync.LoopThread`: use Limitful from synchronous code.

One event loop per process runs in a daemon thread. A caller thread hands it a
function and blocks, or takes a `concurrent.futures.Future`. Everything that
crosses threads goes through `call_soon_threadsafe` and `Future`.
"""

import asyncio
import inspect
import os
import threading
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import Future, wait
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from functools import partial
from types import TracebackType
from typing import Any, Generic, Self, TypeVar, TypeVarTuple

from ._errors import ControllerClosedError, JobCancelledError, LimitfulError
from ._options import context_without_job
from ._outcomes import outcome_copy
from ._time import optional_seconds

__all__ = ["LoopThread"]

T = TypeVar("T")
R = TypeVar("R")
Ts = TypeVarTuple("Ts")

# Loop passes a finished call gets to deliver its result after the lifespan exits.
_DELIVERY_PASSES = 100


@dataclass(frozen=True, slots=True)
class _Returned(Generic[R]):
    value: R


@dataclass(frozen=True, slots=True)
class _Raised:
    error: BaseException


class _Run(Generic[T]):
    """One loop thread and the one entry of the lifespan that lives on it."""

    thread: threading.Thread
    # Set on the loop, under the lock, before anything else can need them.
    stop: asyncio.Event
    serving: "asyncio.Task[None]"

    def __init__(self) -> None:
        # Cancelled when `close()` arrived before the start was over.
        self.ready: Future[T] = Future()
        # Only while the loop accepts work from other threads.
        self.loop: asyncio.AbstractEventLoop | None = None
        self.entered = False
        self.start_abandoned = False
        # Why the lifespan's exit, or the loop itself, failed.
        self.failure: BaseException | None = None
        self.tasks: set[asyncio.Task[Any]] = set()
        # Futures handed to callers and not settled yet: none may be left behind.
        self.pending: set[Future[Any]] = set()


class _Process(Generic[T]):
    """What one process id owns. A forked child gets its own, with its own lock."""

    def __init__(self, *, close_requested: bool) -> None:
        self.lock = threading.Lock()
        self.run: _Run[T] | None = None
        self.close_requested = close_requested
        self.lifespan_ended = False

    @property
    def closed(self) -> bool:
        return self.close_requested or self.lifespan_ended


class LoopThread(Generic[T]):
    """One asyncio loop in a daemon thread per process, started on first use.

    `lifespan` builds the application's async resources on that loop and is
    entered on first use in each process (a forked child starts its own);
    `close()` exits it there, so its own `async with` order decides the drain.

    If entering the lifespan fails, every caller waiting for it gets the error
    and the next use tries again. If the lifespan ends by itself after that, the
    bridge is closed. Nothing is registered with `atexit`.
    """

    def __init__(
        self,
        lifespan: Callable[[], AbstractAsyncContextManager[T]],
        /,
        *,
        name: str = "limitful-loop",
    ) -> None:
        # A `@asynccontextmanager` instance is callable too. A class with `__aenter__`
        # is not an instance of this, so it stays a valid factory.
        given: object = lifespan
        if not callable(given) or isinstance(given, AbstractAsyncContextManager):
            raise TypeError(
                "lifespan must be a function that returns an async context manager: "
                "pass the function itself, not the result of calling it"
            )
        # Checked at run time too, for callers without a type checker.
        if not isinstance(name, str):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise TypeError(f"name must be a string, got {type(name).__name__}")
        if not name:
            raise ValueError("name must not be empty")
        self._lifespan = lifespan
        self._name = name
        # Keyed by process id. A parent's entry is kept and never touched: its loop
        # and tasks must not be finalized in a child.
        self._processes: dict[int, _Process[T]] = {}

    @property
    def resources(self) -> T:
        """What the lifespan yielded, starting the bridge on first use."""
        run = self._process().run
        # On the loop itself, so that a draining job can still reach its clients.
        on_loop = run is not None and threading.current_thread() is run.thread
        if run is not None and on_loop and run.ready.done() and not run.ready.cancelled():
            return run.ready.result()
        _, run = self._ensure_run()
        return self._await_ready(run, None)

    def call(
        self,
        fn: Callable[[*Ts], Awaitable[R]],
        /,
        *args: *Ts,
        timeout: float | timedelta | None = None,
    ) -> R:
        """Run `await fn(*args)` on the loop and block this thread until it ends.

        `timeout` bounds the whole call, including a first start. When it
        expires the call is cancelled and the builtin `TimeoutError` is raised.
        """
        _require_function(fn, "call")
        seconds = optional_seconds(timeout, "timeout")
        if self._on_loop_thread():
            raise RuntimeError(
                f"{self._name!r}: bridge.call() from the bridge's own loop thread would wait "
                "for itself; in async code, await the function directly"
            )
        if seconds is not None:
            seconds = min(seconds, threading.TIMEOUT_MAX)
        started = time.monotonic()
        process, run = self._ensure_run()
        self._await_ready(run, seconds)
        future = self._hand_off(process, run, fn, args)
        try:
            remaining = (
                None if seconds is None else max(0.0, seconds - (time.monotonic() - started))
            )
            done, _ = wait((future,), remaining)
        except BaseException:
            future.cancel()  # the caller gave up, for example on Ctrl+C
            raise
        # `cancel` fails when the result landed after all; then it is returned.
        if not done and future.cancel():
            raise TimeoutError(
                f"{self._name!r}: the call did not finish within {seconds}s and was cancelled"
            )
        return future.result()

    def submit(self, fn: Callable[[*Ts], Awaitable[R]], /, *args: *Ts) -> Future[R]:
        """Start `fn(*args)` on the loop and return its future without waiting.

        A first use still blocks while the lifespan is entered. Cancelling the
        future cancels the call.
        """
        _require_function(fn, "submit")
        process, run = self._ensure_run()
        self._await_ready(run, None)
        return self._hand_off(process, run, fn, args)

    def close(self) -> None:
        """Exit the lifespan on the loop, stop the loop and join its thread.

        Calls still running once the lifespan has exited are cancelled, and
        their callers get `JobCancelledError`. An error from the exit is raised,
        by this and by every later `close()`. A job must not close its own
        bridge, not even through `to_thread`: `close()` would wait for that job.

        Call it before the interpreter starts to exit. From an `atexit` hook the
        drain still runs, but Python has shut its executors down by then, so a
        job that needs a thread (`to_thread`, a DNS lookup) fails.
        """
        process = self._process()
        with process.lock:
            run = process.run
            if run is not None and threading.current_thread() is run.thread:
                raise RuntimeError(
                    f"{self._name!r}: close() cannot run on the bridge's own loop thread, "
                    "which it has to join; close it from another thread"
                )
            process.close_requested = True
            if run is not None and run.loop is not None:
                run.loop.call_soon_threadsafe(self._stop, run)
        if run is not None:
            run.thread.join()
            if run.failure is not None:
                raise _for_one_caller(run.failure)

    def __enter__(self) -> Self:
        if self._process().closed:
            raise ControllerClosedError(source=self._name)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    # Caller threads

    def _process(self) -> _Process[T]:
        pid = os.getpid()
        process = self._processes.get(pid)
        if process is None:
            # A fork inherits the user's `close()`, but not a lifespan that ended.
            closed = any(other.close_requested for other in list(self._processes.values()))
            process = self._processes.setdefault(pid, _Process[T](close_requested=closed))
        return process

    def _on_loop_thread(self) -> bool:
        run = self._process().run
        return run is not None and threading.current_thread() is run.thread

    def _closed_error(self, process: _Process[T]) -> ControllerClosedError:
        error = ControllerClosedError(source=self._name)
        if process.run is not None:
            error.__cause__ = process.run.failure
        return error

    def _ensure_run(self) -> tuple[_Process[T], _Run[T]]:
        process = self._process()
        with process.lock:
            if process.closed:
                raise self._closed_error(process)
            run = process.run
            if run is None:
                run = _Run[T]()
                run.thread = threading.Thread(
                    target=self._run_loop, args=(process, run), name=self._name, daemon=True
                )
                run.thread.start()
                process.run = run
        return process, run

    def _await_ready(self, run: _Run[T], seconds: float | None) -> T:
        if not run.ready.done():
            if threading.current_thread() is run.thread:
                raise RuntimeError(
                    f"{self._name!r}: the lifespan used its own bridge, which is not started yet"
                )
            done: set[Future[T]] = set()
            try:
                done, _ = wait((run.ready,), seconds)
            finally:
                if not done:
                    run.start_abandoned = True
            if not done:
                raise TimeoutError(f"{self._name!r}: the bridge did not start within {seconds}s")
        if run.ready.cancelled():
            run.thread.join()
            # Made here, so that every caller gets an instance of its own.
            raise ControllerClosedError(source=self._name)
        error = run.ready.exception()
        if error is not None:
            run.thread.join()  # so a failed start leaves no thread behind
            raise _for_one_caller(error)
        return run.ready.result()

    def _hand_off(
        self,
        process: _Process[T],
        run: _Run[T],
        fn: Callable[[*Ts], Awaitable[R]],
        args: tuple[*Ts],
    ) -> Future[R]:
        future: Future[R] = Future()
        # The lock orders this against `close()`: what is accepted here is started
        # on the loop before the lifespan begins to exit.
        with process.lock:
            if process.closed or run.loop is None:
                raise self._closed_error(process)
            run.pending.add(future)
            run.loop.call_soon_threadsafe(self._spawn, run, future, partial(fn, *args))
        return future

    # The loop thread

    def _run_loop(self, process: _Process[T], run: _Run[T]) -> None:
        error: BaseException | None = None
        try:
            with asyncio.Runner() as runner:
                # The lifespan belongs to every caller, not to the job of the first one.
                runner.run(self._serve(process, run), context=context_without_job())
        except BaseException as caught:
            error = caught
        with process.lock:
            # Without a close, a failed start is forgotten and the next use tries again.
            if run.entered or process.close_requested:
                if not run.entered and isinstance(error, asyncio.CancelledError):
                    error = None  # the start was cancelled by `close()` itself
                run.failure = error
            else:
                process.run = None
            abandoned, run.pending = run.pending, set()
        for future in abandoned:  # only after the loop itself broke down
            if future.set_running_or_notify_cancel():
                future.set_exception(JobCancelledError("executing", source=self._name))
        if not run.entered:
            if error is None:
                _cancel_ready(run)
            else:
                run.ready.set_exception(error)

    async def _serve(self, process: _Process[T], run: _Run[T]) -> None:
        serving = asyncio.current_task()
        assert serving is not None
        with process.lock:
            if process.close_requested:
                return
            run.serving = serving
            run.stop = asyncio.Event()
            run.loop = asyncio.get_running_loop()
        try:
            async with self._lifespan() as resources:
                run.entered = True
                # A close that arrived during the entry leaves nothing to serve.
                if not process.close_requested:
                    run.ready.set_result(resources)
                    await run.stop.wait()
        except Exception as error:
            # Whoever stopped waiting for this start would never hear of it.
            if run.start_abandoned and not run.entered and not process.close_requested:
                asyncio.get_running_loop().call_exception_handler(
                    {"message": f"{self._name!r}: the bridge failed to start", "exception": error}
                )
            raise
        finally:
            with process.lock:
                run.loop = None
                if run.entered:
                    process.lifespan_ended = True
            if run.entered:
                if not run.ready.done():
                    _cancel_ready(run)
                await self._end_calls(run)

    def _stop(self, run: _Run[T]) -> None:
        run.stop.set()
        if not run.entered:
            run.serving.cancel()

    async def _end_calls(self, run: _Run[T]) -> None:
        for _ in range(_DELIVERY_PASSES):
            # Always once: a call accepted just before the close may not have started.
            await asyncio.sleep(0)
            if not run.tasks:
                return
        for task in run.tasks:
            task.cancel()
        await asyncio.wait(run.tasks)

    def _spawn(self, run: _Run[T], future: Future[R], fn: Callable[[], Awaitable[R]]) -> None:
        if future.cancelled():
            self._settle(run, future, None)
            return
        loop = asyncio.get_running_loop()
        task = loop.create_task(_invoke(fn))
        run.tasks.add(task)
        task.add_done_callback(partial(self._finished, run, future))

        def cancel_task(settled: Future[R]) -> None:
            # Runs in whichever thread settles the future.
            if settled.cancelled() and not loop.is_closed():
                loop.call_soon_threadsafe(task.cancel)

        future.add_done_callback(cancel_task)

    def _finished(
        self, run: _Run[T], future: Future[R], task: "asyncio.Task[_Returned[R] | _Raised]"
    ) -> None:
        run.tasks.discard(task)
        self._settle(run, future, None if task.cancelled() else task.result())

    def _settle(
        self, run: _Run[T], future: Future[R], outcome: _Returned[R] | _Raised | None
    ) -> None:
        """Give `future` its one answer. `None` means the task was cancelled."""
        run.pending.discard(future)
        if not future.set_running_or_notify_cancel():
            # The caller gave up; an error raised since then still has to be seen.
            if isinstance(outcome, _Raised):
                asyncio.get_running_loop().call_exception_handler(
                    {
                        "message": f"{self._name!r}: a cancelled call raised",
                        "exception": outcome.error,
                    }
                )
        elif outcome is None:
            future.set_exception(JobCancelledError("executing", source=self._name))
        elif isinstance(outcome, _Raised):
            future.set_exception(outcome.error)
        else:
            future.set_result(outcome.value)


async def _invoke(fn: Callable[[], Awaitable[R]]) -> _Returned[R] | _Raised:
    # Returned rather than raised, so that a KeyboardInterrupt or SystemExit reaches
    # the caller's thread instead of stopping the loop for everyone.
    try:
        return _Returned(await fn())
    except asyncio.CancelledError as error:
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            raise
        return _Raised(error)  # the function raised it itself
    except BaseException as error:
        return _Raised(error)


def _for_one_caller(error: BaseException) -> BaseException:
    """The error to raise in one of the several callers that all receive it."""
    if isinstance(error, LimitfulError):
        # An outer controller marks what it receives, so each caller needs its own.
        return outcome_copy(error).with_traceback(error.__traceback__)
    return error


def _cancel_ready(run: _Run[T]) -> None:
    run.ready.cancel()
    run.ready.set_running_or_notify_cancel()  # wakes the threads in `wait`


def _require_function(fn: object, method: str) -> None:
    if inspect.iscoroutine(fn):
        fn.close()  # or Python warns that it was never awaited
        raise TypeError(
            f"bridge.{method}() takes a function and its arguments, not a coroutine object: "
            f"write bridge.{method}(fetch, user_id), not bridge.{method}(fetch(user_id))"
        )
    if not callable(fn):
        raise TypeError(f"bridge.{method}() takes a function, got {type(fn).__name__}")
