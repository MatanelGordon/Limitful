"""The values an accumulator hands out: snapshots and compensation contexts."""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Generic, Literal, TypeVar

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type
T = TypeVar("T")

AbandonReason = Literal[
    "caller-cancelled", "caller-timed-out", "batch-timed-out", "instance-cancelled"
]


@dataclass(frozen=True, slots=True)
class Totals:
    """Counts of items since the accumulator was created."""

    accepted: int
    started: int
    succeeded: int
    failed: int
    rejected: int
    cancelled: int
    timed_out: int


@dataclass(frozen=True, slots=True)
class AffectedItem(Generic[I, T]):
    """One item whose caller did not receive the batch's entry for it.

    `result` is that entry, or the batch's exception when it raised, was
    cancelled, or returned no entry for the item.
    """

    item: I
    job_id: str
    reason: AbandonReason
    result: T | Exception


@dataclass(frozen=True, slots=True)
class Compensation(Generic[I, T]):
    """What a compensation function receives about one finished batch.

    `affected` holds only the items whose callers did not receive their entry.
    """

    batch_id: str
    batch_size: int
    affected: Sequence[AffectedItem[I, T]]
    batch_error: Exception | None
    batch_timed_out: bool


@dataclass(frozen=True, slots=True)
class AccumulatorSnapshot:
    """A point-in-time view of an accumulator. `queued_weight` is `None` when unweighted."""

    queued: int
    current_batch_size: int
    in_flight_batches: int
    totals: Totals
    queued_weight: int | None
