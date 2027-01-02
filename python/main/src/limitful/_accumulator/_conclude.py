"""What each caller of a finished batch gets, decided from how the batch ended."""

import asyncio
from collections.abc import Hashable
from dataclasses import dataclass
from typing import Generic, TypeVar, cast

from .._errors import (
    ContractViolationError,
    JobCancelledError,
    LimitfulError,
    TimedOutError,
)
from .._events import JobOutcome
from .._outcomes import outcome_copy
from ._correlate import Mismatch, ResultShapeError, correlate, job_cancelled
from ._records import Batch, Delivery, Item, failure
from ._values import AbandonReason

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type


@dataclass(frozen=True, slots=True)
class Settlement(Generic[I]):
    """How one item ends. `reason` is set when its entry is not what it receives."""

    item: Item[I]
    delivery: Delivery
    outcome: JobOutcome
    reason: AbandonReason | None = None


def _outcome_of(delivery: Delivery) -> JobOutcome:
    error = delivery.error
    if error is None:
        return "succeeded"
    if isinstance(error, TimedOutError) and not delivery.from_job:
        return "timed-out"
    if isinstance(error, JobCancelledError) and not delivery.from_job:
        return "cancelled"
    return "failed"


def _for_one_caller(error: BaseException) -> BaseException:
    """A controller's Limitful outcome is copied; any other exception is its own."""
    return outcome_copy(error) if isinstance(error, LimitfulError) else error


def _settlement(
    item: Item[I], delivery: Delivery, reason: AbandonReason | None = None
) -> Settlement[I]:
    return Settlement(item, delivery, _outcome_of(delivery), reason)


def refuse(batch: Batch[I], *, source: str) -> list[Settlement[I]]:
    """The batch function never ran: a controller refused the batch, or it was cancelled."""
    error = batch.task_error
    settlements: list[Settlement[I]] = []
    for item in batch.members:
        outcome: BaseException
        if error is None:
            outcome = ContractViolationError(
                "the controller returned without running the batch",
                source=source,
                job_id=item.job_id,
            )
        elif isinstance(error, asyncio.CancelledError):
            outcome = JobCancelledError("queued", source=source, job_id=item.job_id)
        else:
            outcome = _for_one_caller(error)
        settlements.append(_settlement(item, failure(outcome)))
    return settlements


def _own_deliveries(
    batch: Batch[I],
    sent: list[Item[I]],
    *,
    source: str,
    keyed: bool,
    mismatch: Mismatch,
) -> list[Delivery]:
    """What the batch function itself did, one delivery per item it received."""
    raised = batch.raised
    if raised is None:
        keys: list[Hashable] | None = [item.key for item in sent] if keyed else None
        try:
            return correlate(
                batch.returned,
                job_ids=[item.job_id for item in sent],
                keys=keys,
                mismatch=mismatch,
                source=source,
            )
        except ResultShapeError as violation:
            return [
                failure(ContractViolationError(str(violation), source=source, job_id=item.job_id))
                for item in sent
            ]
        except BaseException as error:
            # Reading the result is still the user's code: a lazy mapping may raise.
            raised = error
    if isinstance(raised, asyncio.CancelledError):
        shared = job_cancelled(raised, source, None)
        batch.error = shared
        return [failure(job_cancelled(raised, source, item.job_id)) for item in sent]
    if isinstance(raised, Exception):
        batch.error = raised
    # One instance for all: each caller marks it in its own frame.
    return [failure(raised, from_job=isinstance(raised, Exception))] * len(sent)


def _override(batch: Batch[I]) -> BaseException | None:
    """The controller's own outcome, when it replaced what the function did."""
    error = batch.task_error
    return None if error is batch.raised else error


def _reason(batch: Batch[I], override: BaseException) -> AbandonReason | None:
    if isinstance(override, TimedOutError):
        return "batch-timed-out"
    if isinstance(override, (asyncio.CancelledError, JobCancelledError)):
        return "instance-cancelled"
    # A controller's wrapper around the function's own failure abandons nothing.
    return None if batch.raised is not None else "instance-cancelled"


def _overridden(
    batch: Batch[I], item: Item[I], override: BaseException, source: str
) -> Settlement[I]:
    """The controller's outcome for one item, a separate instance for each caller."""
    error: BaseException
    if isinstance(override, asyncio.CancelledError):
        error = job_cancelled(override, source, item.job_id)
    else:
        error = _for_one_caller(override)
    return _settlement(item, failure(error), _reason(batch, override))


def abandon(batch: Batch[I], *, source: str) -> list[Settlement[I]]:
    """The controller gave up while the function still runs: callers hear now (D-248)."""
    override = batch.task_error
    assert override is not None
    return [_overridden(batch, item, override, source) for item in batch.sent or ()]


def conclude(
    batch: Batch[I], *, source: str, keyed: bool, mismatch: Mismatch
) -> tuple[list[Settlement[I]], JobOutcome, Exception | None]:
    """Settle a batch whose function has ended; also records its compensation results."""
    sent = list(batch.sent or ())
    own = _own_deliveries(batch, sent, source=source, keyed=keyed, mismatch=mismatch)
    for item, delivery in zip(sent, own, strict=True):
        if batch.error is not None and delivery.error is not None:
            batch.results[item] = batch.error
        else:
            batch.results[item] = delivery.value if delivery.error is None else delivery.error

    override = _override(batch)
    settlements = [
        _settlement(item, delivery)
        if override is None
        else _overridden(batch, item, override, source)
        for item, delivery in zip(sent, own, strict=True)
    ]

    return settlements, _batch_outcome(batch, own, override), _batch_error(batch, own)


def _violated(own: list[Delivery]) -> bool:
    """Whether the result as a whole broke the batch function's contract."""
    return bool(own) and all(
        isinstance(delivery.error, ContractViolationError) and not delivery.from_job
        for delivery in own
    )


def _batch_error(batch: Batch[I], own: list[Delivery]) -> Exception | None:
    """The failure of the batch function itself. Being cancelled is not one."""
    if isinstance(batch.raised, asyncio.CancelledError):
        return None
    if batch.error is None and _violated(own):
        # A copy: the first caller receives, and may mark, the original.
        return outcome_copy(cast("ContractViolationError", own[0].error))
    return batch.error


def _batch_outcome(
    batch: Batch[I], own: list[Delivery], override: BaseException | None
) -> JobOutcome:
    if batch.timed_out or isinstance(override, TimedOutError):
        batch.timed_out = True
        return "timed-out"
    if (
        batch.cancelled
        or isinstance(batch.raised, asyncio.CancelledError)
        or isinstance(override, (asyncio.CancelledError, JobCancelledError))
    ):
        return "cancelled"
    if (
        override is not None
        or batch.raised is not None
        or batch.error is not None
        or _violated(own)
    ):
        return "failed"
    return "succeeded"
