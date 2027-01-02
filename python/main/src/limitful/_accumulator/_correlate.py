"""Matching a batch function's result back to the items it received."""

import asyncio
from collections.abc import Hashable, Mapping, Sequence
from typing import Literal, cast

from .._errors import ContractViolationError, JobCancelledError
from ._records import Delivery, failure

Mismatch = Literal["fail-batch", "fail-missing"]


class ResultShapeError(Exception):
    """The result has the wrong shape; the message says how."""


def job_cancelled(cause: BaseException, source: str, job_id: str | None) -> JobCancelledError:
    """The outcome of work that ended in a `CancelledError` of its own or of the instance."""
    error = JobCancelledError("executing", source=source, job_id=job_id)
    error.__cause__ = cause
    return error


def _entry(entry: object, source: str, job_id: str) -> Delivery:
    # `gather(return_exceptions=True)` hands back CancelledError instances; handing
    # one out as a value, or raising it as the caller's own, would both be wrong.
    if isinstance(entry, asyncio.CancelledError):
        return failure(job_cancelled(entry, source, job_id))
    if isinstance(entry, BaseException):
        return failure(entry, from_job=isinstance(entry, Exception))
    return Delivery(value=entry)


def _positional(result: object, count: int, mismatch: Mismatch) -> list[object]:
    # A str or a Mapping iterates, and would silently hand out the wrong things.
    if not isinstance(result, Sequence) or isinstance(result, (str, bytes, bytearray)):
        raise ResultShapeError(
            f"the batch function returned {type(result).__name__}, not a sequence"
        )
    entries = list(cast("Sequence[object]", result))
    if len(entries) != count and mismatch == "fail-batch":
        raise ResultShapeError(
            f"the batch function returned {len(entries)} results for {count} items"
        )
    return entries[:count]


def _keyed(result: object, keys: Sequence[Hashable]) -> list[object]:
    if not isinstance(result, Mapping):
        raise ResultShapeError(
            f"the batch function returned {type(result).__name__}, not a mapping"
        )
    mapping = cast("Mapping[Hashable, object]", result)
    entries: list[object] = []
    for key in keys:
        if key not in mapping:
            raise ResultShapeError(f"the batch function returned no result for the key {key!r}")
        entries.append(mapping[key])
    return entries


def correlate(
    result: object,
    *,
    job_ids: Sequence[str],
    keys: Sequence[Hashable] | None,
    mismatch: Mismatch,
    source: str,
) -> list[Delivery]:
    """One delivery per item, in the order the batch function received them.

    Raises `ResultShapeError` when the whole batch broke its contract. In `fail-missing`
    mode, items beyond the returned prefix fail on their own.
    """
    entries = _positional(result, len(job_ids), mismatch) if keys is None else _keyed(result, keys)
    deliveries = [
        _entry(entry, source, job_id) for entry, job_id in zip(entries, job_ids, strict=False)
    ]
    for job_id in job_ids[len(deliveries) :]:
        deliveries.append(
            failure(
                ContractViolationError(
                    "the batch function returned no result for this item",
                    source=source,
                    job_id=job_id,
                )
            )
        )
    return deliveries
