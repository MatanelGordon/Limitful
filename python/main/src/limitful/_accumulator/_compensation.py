"""Running the compensation function once for a finished batch (D-188)."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

from .._errors import JobCancelledError
from .._events import CompensationFailed, EventHub
from .._options import JobInfo, reset_current_job, set_current_job
from .._time import Clock
from ._records import Batch
from ._values import AffectedItem, Compensation

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type


async def run_compensation(
    compensate: Callable[[Any], Awaitable[None]],
    batch: Batch[I],
    *,
    info: JobInfo,
    clock: Clock,
    hub: EventHub,
) -> None:
    """Hand the affected items to `compensate`. Its failure never reaches a caller."""
    # The callers just answered resume first, so one that was cancelled in that
    # same instant, and so never received its entry, is counted.
    await asyncio.sleep(0)
    sent = batch.sent or {}
    affected: tuple[AffectedItem[Any, Any], ...] = tuple(
        AffectedItem(item.value, item.job_id, batch.abandoned[item], batch.results[item])
        for item in sent
        if item in batch.abandoned
    )
    if not affected:
        return
    context: Compensation[Any, Any] = Compensation(
        batch.batch_id, len(sent), affected, batch.error, batch.timed_out
    )
    token = set_current_job(info)
    try:
        await compensate(context)
    except asyncio.CancelledError as cancelled:
        task = asyncio.current_task()
        if task is not None and task.cancelling():
            raise
        # The function's own awaitable was cancelled; that is its failure.
        error = JobCancelledError("executing", source=info.controller, job_id=info.id)
        error.__cause__ = cancelled
        _report(hub, clock, info, error, affected)
    except Exception as failed:
        _report(hub, clock, info, failed, affected)
    finally:
        reset_current_job(token)


def _report(
    hub: EventHub,
    clock: Clock,
    info: JobInfo,
    error: Exception,
    affected: tuple[object, ...],
) -> None:
    if hub.has_listeners:
        hub.emit(CompensationFailed(info.controller, clock.now(), info.id, error, affected))
    else:
        # Nobody may be subscribed, and a lost undo must not be silent.
        message = f"compensation for a batch of {info.controller!r} failed"
        asyncio.get_running_loop().call_exception_handler({"message": message, "exception": error})
