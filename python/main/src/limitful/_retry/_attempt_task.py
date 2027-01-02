"""One attempt in a task of its own.

CPython 3.11 and 3.12 can leave a task marked as cancelling after a `TaskGroup` in it
fails while exiting. Giving each attempt its own task keeps that mark off the
caller, whose counter then moves only when somebody really asks it to stop.

At event loop teardown an attempt may be cancelled twice (by the loop, then by its
cancelled caller), so cleanup inside a retried function must tolerate a second
cancellation, as under a `TaskGroup`.
"""

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar, cast

from .._outcomes import adopt_job_failure

T = TypeVar("T")


class NotAwaitableError(TypeError):
    """The function given to retry returned something that cannot be awaited."""


def awaitable(returned: Awaitable[T]) -> Awaitable[T]:
    """Return what the function gave back, or refuse a plain (not async) function."""
    # Checked for untyped callers: retrying "cannot await" would repeat the side effect.
    if not inspect.isawaitable(cast("object", returned)):
        raise NotAwaitableError(
            "retry needs an async function: it returned "
            f"{type(returned).__name__}, which cannot be awaited"
        )
    return returned


@dataclass(frozen=True, slots=True)
class _Interrupt:
    error: BaseException


async def _carry(
    call: Callable[[], Awaitable[T]], caller: "asyncio.Task[object] | None", baseline: int
) -> T | _Interrupt:
    # This task starts a tick after it was made. A cancellation of the caller that
    # landed in between has not reached it yet, and nothing may start after one.
    if caller is not None and caller.cancelling() > baseline:
        raise asyncio.CancelledError
    try:
        return await call()
    except (KeyboardInterrupt, SystemExit) as error:
        # A task would also throw these straight out of the event loop; the caller
        # must see them in its own frame.
        return _Interrupt(error)


async def _stop(attempt: "asyncio.Task[T | _Interrupt]") -> BaseException | None:
    """Cancel `attempt`, wait until it has really ended, and return what it raised."""
    attempt.cancel()
    while not attempt.done():
        try:
            await asyncio.wait((attempt,))
        except asyncio.CancelledError:
            # A further request reaches the function, as with a direct await. The
            # first one is what the caller of this coroutine re-raises.
            attempt.cancel()
    if attempt.cancelled():
        return None
    error = attempt.exception()
    if error is None:
        result = attempt.result()
        if isinstance(result, _Interrupt):
            raise result.error
    return error


async def in_own_task(call: Callable[[], Awaitable[T]], name: str) -> T:
    """Await `call()` in a new task, which ends before this returns or raises.

    The task gets a copy of the context, so variables set inside do not come back.
    """
    caller = asyncio.current_task()
    baseline = 0 if caller is None else caller.cancelling()
    attempt = asyncio.get_running_loop().create_task(_carry(call, caller, baseline), name=name)
    try:
        try:
            await asyncio.wait((attempt,))
        except asyncio.CancelledError as cancelled:
            error = await _stop(attempt)
            if error is not None:
                raise cancelled from error
            raise
        try:
            result = attempt.result()
        except Exception as error:
            # A submission made inside the attempt stamped its origin for that task.
            # Taken over here, so this caller is not told about another caller's job.
            adopt_job_failure(error, made_by=attempt)
            raise
        if isinstance(result, _Interrupt):
            raise result.error
        return result
    finally:
        # What the task raised holds this frame in its traceback: do not close the cycle.
        del attempt
