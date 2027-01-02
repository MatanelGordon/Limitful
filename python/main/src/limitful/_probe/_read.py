"""One read of a probe: the user's function, bounded by a deadline."""

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

from .._errors import TimedOutError
from .._time import Clock

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class Success(Generic[T]):
    """The read returned in time."""

    value: T


@dataclass(frozen=True, slots=True)
class Failure:
    """The read did not produce a value. `from_read` is False for a library error.

    `announced` means the error already went to `overrun`, at the deadline.
    """

    error: Exception
    from_read: bool
    announced: bool = False


async def _invoke(read: Callable[[], Awaitable[T]]) -> T:
    # Inside a task, so that a function raising before it returns an awaitable
    # fails the read like any other failure.
    return await read()


def _raised(call: "asyncio.Task[T]") -> Exception | None:
    """What a finished call raised, as an `Exception` whatever it was."""
    try:
        call.result()
    except Exception as error:
        return error
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as error:
        # Includes a CancelledError that the probe did not ask for: left alone it
        # would end the refreshing task without a word.
        wrapped = RuntimeError(f"the read raised {type(error).__name__}, which the probe did not")
        wrapped.__cause__ = error
        return wrapped
    return None


def _raised_while_cancelling(call: "asyncio.Task[T]") -> Exception | None:
    """As `_raised`, for a call the probe cancelled: ending cancelled is expected."""
    return None if call.cancelled() else _raised(call)


async def bounded_read(
    read: Callable[[], Awaitable[T]],
    clock: Clock,
    deadline: float,
    *,
    source: str,
    overrun: Callable[[TimedOutError], None],
    abandoned: Callable[[Exception], None],
) -> Success[T] | Failure:
    """Run `read` and cancel it at `deadline`. Returns only once it has ended.

    A read that does not end when cancelled is reported to `overrun` at once, so
    that nobody has to wait for it to learn that it was too slow. What it raises
    later becomes that error's cause.

    Cancelling this coroutine cancels the read; an error the read raises while
    stopping then goes to `abandoned`, since there is no result to carry it.
    """
    loop = asyncio.get_running_loop()
    call = loop.create_task(_invoke(read))
    timer = loop.create_task(clock.sleep_until(deadline))
    expired: TimedOutError | None = None
    try:
        await asyncio.wait((call, timer), return_when=asyncio.FIRST_COMPLETED)
        overdue = not call.done()
        broken: BaseException | None = None
        if overdue:
            call.cancel()
            broken = None if timer.cancelled() else timer.exception()
        timer.cancel()
        if overdue and broken is None:
            # One pass lets a read that stops at once do so, with what it raised.
            await asyncio.sleep(0)
            if not call.done():
                expired = TimedOutError("execution", source=source)
                overrun(expired)
        await asyncio.wait((call, timer))
    except asyncio.CancelledError:
        call.cancel()
        timer.cancel()
        await asyncio.wait((call, timer))
        error = _raised_while_cancelling(call)
        if error is not None:
            if expired is None:
                abandoned(error)
            else:
                expired.__cause__ = error  # one read is one failure
        raise

    if not overdue:
        error = _raised(call)
        return Success(call.result()) if error is None else Failure(error, from_read=True)
    if isinstance(broken, Exception):
        return Failure(broken, from_read=False)
    # A value that arrives after the deadline is discarded: the read was too slow.
    announced = expired is not None
    if expired is None:
        expired = TimedOutError("execution", source=source)
    expired.__cause__ = _raised_while_cancelling(call)
    return Failure(expired, from_read=False, announced=announced)
