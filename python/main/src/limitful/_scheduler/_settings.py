"""The validated queue options every controller shares."""

from dataclasses import dataclass

from .._errors import describe
from .._options import DEFAULT_MAX_QUEUED, Overflow, Reject, UnboundedWait, Wait, require_int
from .._time import optional_seconds


@dataclass(frozen=True, slots=True)
class QueueSettings:
    """One scheduler's queue bound, overflow policy and stage timeouts, in seconds."""

    max_queued: int = DEFAULT_MAX_QUEUED
    overflow: Overflow = Reject()
    pre_admission_timeout: float | None = None
    queue_wait_timeout: float | None = None
    execution_timeout: float | None = None


def queue_settings(
    *,
    max_queued: object,
    overflow: object,
    pre_admission_timeout: object,
    queue_wait_timeout: object,
    execution_timeout: object,
) -> QueueSettings:
    """Validate constructor arguments, naming the one that is wrong."""
    if not isinstance(overflow, (Reject, Wait, UnboundedWait)):
        raise TypeError(
            "overflow must be Reject(), Wait(max_waiting=n) or UnboundedWait(), "
            f"got {describe(overflow):.60}"
        )
    return QueueSettings(
        max_queued=require_int(max_queued, "max_queued", minimum=1),
        overflow=overflow,
        pre_admission_timeout=optional_seconds(pre_admission_timeout, "pre_admission_timeout"),
        queue_wait_timeout=optional_seconds(queue_wait_timeout, "queue_wait_timeout"),
        execution_timeout=optional_seconds(execution_timeout, "execution_timeout"),
    )
