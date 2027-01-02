"""Every exception and warning of the Limitful v1 surface.

Each error carries `source`, the name of the utility that raised it, and
`job_id`, or `None` when the call was refused before it became a job.
"""

from collections.abc import Hashable, Sequence
from typing import Any, Literal, Self

TimeoutStage = Literal["pre-admission", "queue-wait", "execution"]
CancelStage = Literal["pre-admission", "queued", "executing"]


def _restore(cls: type[BaseException], args: tuple[object, ...]) -> BaseException:
    # Rebuilt without __init__, whose parameters are not what `args` holds.
    error = cls.__new__(cls, *args)
    error.args = args
    return error


def describe(value: object) -> str:
    """`repr(value)` for an error message, or the type's qualified name when that raises."""
    try:
        return repr(value)
    except Exception:
        # The message is about another failure, which this one must not replace.
        return type(value).__qualname__


def _provenance(source: str | None, job_id: str | None) -> str:
    parts: list[str] = []
    if source is not None:
        parts.append(f"source={describe(source)}")
    if job_id is not None:
        parts.append(f"job_id={describe(job_id)}")
    return f" ({', '.join(parts)})" if parts else ""


class LimitfulError(Exception):
    """The root of every error that is a Limitful outcome."""

    _default = "Limitful could not complete the call"
    _source: str | None = None
    _job_id: str | None = None

    def __init__(
        self,
        message: str | None = None,
        *,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(self._default if message is None else message)
        self._source = source
        self._job_id = job_id

    @property
    def source(self) -> str | None:
        """The `name` of the controller or utility that raised the error."""
        return self._source

    @property
    def job_id(self) -> str | None:
        """The submission the error belongs to, if it became a job."""
        return self._job_id

    def __str__(self) -> str:
        return f"{super().__str__()}{_provenance(self._source, self._job_id)}"

    def __reduce__(self) -> tuple[Any, ...]:
        return (_restore, (type(self), self.args), self.__dict__)


class RejectedError(LimitfulError):
    """The work was refused admission and never ran."""

    _default = "the submission was rejected"


class QueueFullError(RejectedError):
    """The queue is full and the overflow policy rejects."""

    _default = "the queue is full"


class WaitingRoomFullError(RejectedError):
    """The queue and the bounded waiting room are both full."""

    _default = "the queue and its waiting room are full"


class DeadlineUnreachableError(RejectedError):
    """The controller can prove the requested start deadline cannot be met."""

    _default = "the deadline cannot be met"


class ControllerClosedError(RejectedError):
    """The resource began shutting down and accepts no new work."""

    _default = "the resource is closed and accepts no new work"


class GroupCapacityReachedError(RejectedError):
    """The active-group limit is reached and no group can be evicted."""

    _default = "the active group limit is reached and no group can be evicted"


class ContractViolationError(LimitfulError):
    """A batch function returned a result of the wrong shape."""

    _default = "the batch function broke its result contract"


class AlreadyQueuedError(RejectedError):
    """A job with the same deduplication key is already queued."""

    __match_args__ = ("key",)

    def __init__(
        self,
        key: Hashable,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message or f"a job with key {describe(key)} is already queued",
            source=source,
            job_id=job_id,
        )
        self.key = key


class UnmatchedGroupError(RejectedError):
    """No static group matched and there is no default group."""

    __match_args__ = ("group",)

    def __init__(
        self,
        group: str,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message or f"no group named {describe(group)} and no default group",
            source=source,
            job_id=job_id,
        )
        self.group = group


class GroupResolutionError(LimitfulError):
    """Resolving a group failed; the resolver's own exception is `__cause__`."""

    __match_args__ = ("group",)

    def __init__(
        self,
        group: str,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message or f"could not resolve group {describe(group)}", source=source, job_id=job_id
        )
        self.group = group


class OverweightItemError(RejectedError):
    """One item weighs more than a whole batch may."""

    __match_args__ = ("weight", "max_batch_weight")

    def __init__(
        self,
        weight: int,
        max_batch_weight: int,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message
            or f"item weight {describe(weight)} exceeds max_batch_weight {describe(max_batch_weight)}",
            source=source,
            job_id=job_id,
        )
        self.weight = weight
        self.max_batch_weight = max_batch_weight


class TimedOutError(LimitfulError, TimeoutError):
    """A configured stage timeout, or a job's start deadline, expired."""

    __match_args__ = ("stage",)

    def __init__(
        self,
        stage: TimeoutStage,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(message or f"timed out during {stage}", source=source, job_id=job_id)
        self.stage: TimeoutStage = stage


class JobCancelledError(LimitfulError):
    """Limitful cancelled the job. A caller's own cancellation is never this."""

    __match_args__ = ("stage",)

    def __init__(
        self,
        stage: CancelStage,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message or f"cancelled by Limitful (stage: {stage})", source=source, job_id=job_id
        )
        self.stage: CancelStage = stage


class InvalidJobOptionsError(LimitfulError, ValueError):
    """A known job option was given an invalid value."""

    __match_args__ = ("reason",)

    def __init__(
        self,
        reason: str,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(message or f"invalid job options: {reason}", source=source, job_id=job_id)
        self.reason = reason


class TaskFailedError(LimitfulError):
    """The job itself raised. Only `capture()` produces this."""

    __match_args__ = ("cause",)

    def __init__(
        self,
        cause: Exception,
        *,
        message: str | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        super().__init__(
            message or f"the job failed: {describe(cause):.400}", source=source, job_id=job_id
        )
        self.cause = cause
        self.__cause__ = cause

    def __setstate__(self, state: dict[str, Any] | None) -> None:
        super().__setstate__(state)
        self.__cause__ = self.cause


def _restore_exhausted(
    cls: type["RetryExhaustedError"],
    message: str,
    errors: Sequence[Exception],
    attempts: int,
    last: Exception,
) -> "RetryExhaustedError":
    return cls(message, errors, attempts=attempts, last=last)


class RetryExhaustedError(ExceptionGroup[Exception], LimitfulError):
    """Every attempt of a retry policy failed; the group holds each failure."""

    _attempts: int
    _last: Exception

    def __new__(
        cls,
        message: str,
        errors: Sequence[Exception],
        *,
        attempts: int | None = None,
        last: Exception | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> Self:
        group = super().__new__(cls, message, errors)
        group._attempts = len(errors) if attempts is None else attempts
        group._last = errors[-1] if last is None else last
        group._source = source
        group._job_id = job_id
        return group

    def __init__(
        self,
        message: str,
        errors: Sequence[Exception],
        *,
        attempts: int | None = None,
        last: Exception | None = None,
        source: str | None = None,
        job_id: str | None = None,
    ) -> None:
        # Everything is set in __new__. Without this method LimitfulError's
        # __init__ would run and replace the group's args.
        pass

    @property
    def attempts(self) -> int:
        """How many attempts were made, also on a part split out by `except*`."""
        return self._attempts

    @property
    def last(self) -> Exception:
        """The final attempt's failure."""
        return self._last

    def derive(self, excs: Sequence[BaseException], /) -> "RetryExhaustedError":  # type: ignore[override]  # an ExceptionGroup subclass only ever holds Exceptions
        """Build a part of this group, as `split` and `except*` require."""
        return RetryExhaustedError(
            self.message,
            [error for error in excs if isinstance(error, Exception)],
            attempts=self._attempts,
            last=self._last,
            source=self._source,
            job_id=self._job_id,
        )

    def __reduce__(self) -> tuple[Any, ...]:
        # The state restores source, job_id and notes.
        return (
            _restore_exhausted,
            (type(self), self.message, self.exceptions, self._attempts, self._last),
            self.__dict__,
        )


class LimitfulWarning(UserWarning):
    """A configuration that runs but does not make sense."""
