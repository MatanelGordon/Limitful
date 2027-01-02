"""Option values, per-job options, and the current job.

Every value here is frozen and validates itself on construction.
"""

from collections.abc import Mapping
from contextvars import Context, ContextVar, Token, copy_context
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal, TypedDict

from ._errors import InvalidJobOptionsError, describe
from ._time import duration_seconds

# D-240: the portable queue bounds.
DEFAULT_MAX_QUEUED = 1024
DEFAULT_CHILD_MAX_QUEUED = 32

_JOB_OPTION_KEYS = ("id", "priority", "deadline", "cost")


def require_int(value: object, name: str, *, minimum: int) -> int:
    """Return `value` if it is an int of at least `minimum`, naming `name` if not."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value < minimum:
        raise ValueError(f"{name} must be at least {minimum}, got {describe(value)}")
    return value


def _require_balance(value: object, name: str, *, minimum: int, capacity: int) -> None:
    if require_int(value, name, minimum=minimum) > capacity:
        raise ValueError(
            f"{name} must not exceed the capacity {describe(capacity)}, got {describe(value)}"
        )


@dataclass(frozen=True, slots=True)
class Reject:
    """Overflow: a submission to a full queue fails at once."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Wait:
    """Overflow: up to `max_waiting` callers wait outside a full queue."""

    max_waiting: int

    def __post_init__(self) -> None:
        require_int(self.max_waiting, "Wait.max_waiting", minimum=1)


@dataclass(frozen=True, slots=True)
class UnboundedWait:
    """Overflow: any number of callers wait, which gives up the memory guarantee."""


@dataclass(frozen=True, slots=True)
class FixedWindow:
    """Throughput strategy: the allowance resets at each window boundary."""


@dataclass(frozen=True, slots=True)
class SlidingWindow:
    """Throughput strategy: the allowance covers any window of one period."""


@dataclass(frozen=True, slots=True)
class TokenBucket:
    """Throughput strategy: tokens refill steadily up to a burst of `capacity`."""

    capacity: int
    initial_tokens: int | None = None

    def __post_init__(self) -> None:
        capacity = require_int(self.capacity, "TokenBucket.capacity", minimum=1)
        if self.initial_tokens is not None:
            _require_balance(
                self.initial_tokens, "TokenBucket.initial_tokens", minimum=0, capacity=capacity
            )


@dataclass(frozen=True, slots=True, kw_only=True)
class ManualQuota:
    """Stored credits that change only when the caller adjusts them."""

    capacity: int
    initial_credits: int

    def __post_init__(self) -> None:
        capacity = require_int(self.capacity, "ManualQuota.capacity", minimum=1)
        _require_balance(
            self.initial_credits, "ManualQuota.initial_credits", minimum=0, capacity=capacity
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class RefillQuota:
    """Stored credits that gain `credits` every `every`, up to `capacity`."""

    capacity: int
    initial_credits: int
    credits: int
    every: float | timedelta

    def __post_init__(self) -> None:
        capacity = require_int(self.capacity, "RefillQuota.capacity", minimum=1)
        _require_balance(
            self.initial_credits, "RefillQuota.initial_credits", minimum=0, capacity=capacity
        )
        require_int(self.credits, "RefillQuota.credits", minimum=1)
        duration_seconds(self.every, "RefillQuota.every")


@dataclass(frozen=True, slots=True, kw_only=True)
class ResetQuota:
    """Stored credits that are replaced by `credits` every `every`."""

    capacity: int
    credits: int
    every: float | timedelta

    def __post_init__(self) -> None:
        capacity = require_int(self.capacity, "ResetQuota.capacity", minimum=1)
        _require_balance(self.credits, "ResetQuota.credits", minimum=1, capacity=capacity)
        duration_seconds(self.every, "ResetQuota.every")


Overflow = Reject | Wait | UnboundedWait
Strategy = FixedWindow | SlidingWindow | TokenBucket
Quota = ManualQuota | RefillQuota | ResetQuota


class RateJobOptions(TypedDict, total=False):
    """Per-job options every controller accepts."""

    id: str
    priority: int
    deadline: float | timedelta


class JobOptions(RateJobOptions, total=False):
    """Per-job options of the controllers that also accept a `cost`."""

    cost: int


@dataclass(frozen=True, slots=True)
class StartEstimate:
    """When a job submitted now could start, and how that was worked out."""

    at: float
    starts_in: float
    basis: Literal["computed", "statistical"]


@dataclass(frozen=True, slots=True)
class JobInfo:
    """What a running job knows about itself."""

    id: str
    controller: str
    task_name: str
    group: str | None


_current_job: ContextVar[JobInfo | None] = ContextVar("limitful_current_job", default=None)


def current_job() -> JobInfo | None:
    """The job this code is running in, or `None` outside one."""
    return _current_job.get()


def set_current_job(info: JobInfo) -> Token[JobInfo | None]:
    """Make `info` the current job in this context; keep the token to undo it."""
    return _current_job.set(info)


def reset_current_job(token: Token[JobInfo | None]) -> None:
    """Restore the current job that `set_current_job` replaced."""
    _current_job.reset(token)


def clear_current_job() -> Token[JobInfo | None]:
    """Make `current_job()` return `None` in this context; undo with `reset_current_job`."""
    return _current_job.set(None)


def context_without_job() -> Context:
    """A copy of the current context in which `current_job()` is `None`."""
    context = copy_context()
    context.run(clear_current_job)
    return context


@dataclass(frozen=True, slots=True)
class ParsedJobOptions:
    """One submission's options, validated once and frozen with the queued job."""

    id: str | None = None
    priority: int = 0
    deadline: float | None = None
    cost: int = 1


def _job_option(key: str, value: object, *, allow_cost: bool) -> object:
    if key == "id":
        if not isinstance(value, str) or not value:
            raise ValueError(f"id must be a non-empty string, got {describe(value)}")
        return value
    if key == "priority":
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"priority must be an int, got {describe(value)}")
        return value
    if key == "deadline":
        return duration_seconds(value, "deadline", allow_zero=True)
    if not allow_cost:
        raise ValueError(
            "cost is not supported by this controller; only throughput limits spend it"
        )
    return require_int(value, "cost", minimum=1)


def parse_job_options(
    options: Mapping[str, object], *, method: str, allow_cost: bool, source: str
) -> ParsedJobOptions:
    """Validate the `**options` of a submission or an advisory query.

    An unknown key is a programming error (`TypeError`); a known key with a bad
    value is `InvalidJobOptionsError`. `deadline` comes back in seconds.
    """
    for key in options:
        if key not in _JOB_OPTION_KEYS:
            advice = (
                "; bind the job's keyword arguments with functools.partial"
                if method == "run"
                else ""
            )
            raise TypeError(f"{method}() got an unexpected keyword {describe(key)}{advice}")
    if not options:
        return ParsedJobOptions()
    parsed: dict[str, object] = {}
    for key, value in options.items():
        try:
            parsed[key] = _job_option(key, value, allow_cost=allow_cost)
        except (TypeError, ValueError) as error:
            raise InvalidJobOptionsError(str(error), source=source) from None
    return ParsedJobOptions(**parsed)  # type: ignore[arg-type]  # each value was checked per key
