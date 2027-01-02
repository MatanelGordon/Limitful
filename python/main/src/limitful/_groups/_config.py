"""`Group` and `GroupConfig`: the declared limits of one group, validated once."""

import inspect
from collections.abc import Callable
from dataclasses import dataclass, fields
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Self

from .._adaptive import AdaptiveCapacityPolicy
from .._adaptive._engine import require_policy
from .._errors import describe
from .._events import OutcomeClass
from .._options import (
    DEFAULT_MAX_QUEUED,
    FixedWindow,
    ManualQuota,
    Overflow,
    Quota,
    RefillQuota,
    Reject,
    ResetQuota,
    SlidingWindow,
    Strategy,
    TokenBucket,
    UnboundedWait,
    Wait,
    require_int,
)
from .._time import Clock, duration_seconds, optional_seconds

_REJECT = Reject()  # frozen, so one instance serves every group

AdaptivePolicy = AdaptiveCapacityPolicy[Any]
# Nothing enforces a scope for a dynamic group yet, so `_build` refuses a value.
SyncScope = object


def _check_queue_options(
    *,
    max_queued: object,
    overflow: object,
    pre_admission_timeout: object,
    queue_wait_timeout: object,
    execution_timeout: object,
) -> None:
    require_int(max_queued, "max_queued", minimum=1)
    if not isinstance(overflow, (Reject, Wait, UnboundedWait)):
        raise TypeError(
            "overflow must be Reject(), Wait(max_waiting=n) or UnboundedWait(), "
            f"got {describe(overflow):.60}"
        )
    optional_seconds(pre_admission_timeout, "pre_admission_timeout")
    optional_seconds(queue_wait_timeout, "queue_wait_timeout")
    optional_seconds(execution_timeout, "execution_timeout")


@dataclass(frozen=True, slots=True, kw_only=True)
class Group:
    """One static group of a `GroupedRateController`: its ceiling and its queue."""

    concurrency: int
    max_queued: int = DEFAULT_MAX_QUEUED
    overflow: Overflow = _REJECT
    pre_admission_timeout: float | timedelta | None = None
    queue_wait_timeout: float | timedelta | None = None
    execution_timeout: float | timedelta | None = None

    def __post_init__(self) -> None:
        require_int(self.concurrency, "concurrency", minimum=1)
        _check_queue_options(
            max_queued=self.max_queued,
            overflow=self.overflow,
            pre_admission_timeout=self.pre_admission_timeout,
            queue_wait_timeout=self.queue_wait_timeout,
            execution_timeout=self.execution_timeout,
        )


class _ConstructedByLimitful:
    """Private token: only `GroupConfig.rate` and `GroupConfig.throughput` build one."""


def _check_pacing(
    *, strategy: object, minimum_start_spacing: object, smooth: object, quota: object
) -> None:
    if not isinstance(strategy, (FixedWindow, SlidingWindow, TokenBucket)):
        raise TypeError(
            "strategy must be FixedWindow(), SlidingWindow() or TokenBucket(capacity=n), "
            f"got {describe(strategy):.60}"
        )
    optional_seconds(minimum_start_spacing, "minimum_start_spacing")
    if not isinstance(smooth, bool):
        raise TypeError(f"smooth must be a bool, got {type(smooth).__name__}")
    if quota is not None and not isinstance(quota, (ManualQuota, RefillQuota, ResetQuota)):
        raise TypeError(
            f"quota must be a ManualQuota, RefillQuota, ResetQuota or None, got {describe(quota):.60}"
        )


def _check_classify(classify: object) -> None:
    if classify is None:
        return
    if not callable(classify) or inspect.iscoroutinefunction(classify):
        raise TypeError("classify must be a synchronous function of the exception, or None")


def _check_clock(clock: object) -> None:
    if clock is None:
        return
    if not all(callable(getattr(clock, name, None)) for name in ("now", "sleep_until")):
        raise TypeError("clock must provide now() and sleep_until(), or be None")


@dataclass(frozen=True, slots=True, init=False)
class GroupConfig:
    """One dynamic group's policy: a `limit`, and a `per` that is `None` for a rate group.

    Build it with `GroupConfig.rate` or `GroupConfig.throughput`. Both require
    `max_queued`: it is multiplied by the number of live groups.
    """

    limit: int
    per: float | timedelta | None
    strategy: Strategy | None
    minimum_start_spacing: float | timedelta | None
    smooth: bool
    quota: Quota | None
    max_queued: int
    overflow: Overflow
    pre_admission_timeout: float | timedelta | None
    queue_wait_timeout: float | timedelta | None
    execution_timeout: float | timedelta | None
    adaptive: AdaptivePolicy | None
    classify: Callable[[Exception], OutcomeClass] | None
    synchronization: SyncScope | None
    clock: Clock | None

    if TYPE_CHECKING:

        def __init__(self, token: _ConstructedByLimitful, /) -> None: ...

    else:

        def __init__(self, *args, **kwargs):
            """Refuse: a config is built by naming its policy."""
            raise TypeError(
                "GroupConfig has no public constructor: use "
                "GroupConfig.rate(limit, max_queued=...) or "
                "GroupConfig.throughput(limit, per, strategy=..., max_queued=...)"
            )

    @classmethod
    def rate(
        cls,
        limit: int,
        *,
        max_queued: int,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: float | timedelta | None = None,
        queue_wait_timeout: float | timedelta | None = None,
        execution_timeout: float | timedelta | None = None,
        adaptive: AdaptivePolicy | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: SyncScope | None = None,
        clock: Clock | None = None,
    ) -> Self:
        """At most `limit` jobs of this group in flight."""
        require_int(limit, "GroupConfig.rate limit", minimum=1)
        return cls._build(
            limit=limit,
            per=None,
            strategy=None,
            minimum_start_spacing=None,
            smooth=False,
            quota=None,
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
            adaptive=adaptive,
            classify=classify,
            synchronization=synchronization,
            clock=clock,
        )

    @classmethod
    def throughput(
        cls,
        limit: int,
        per: float | timedelta,
        *,
        strategy: Strategy,
        max_queued: int,
        minimum_start_spacing: float | timedelta | None = None,
        smooth: bool = False,
        quota: Quota | None = None,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: float | timedelta | None = None,
        queue_wait_timeout: float | timedelta | None = None,
        execution_timeout: float | timedelta | None = None,
        adaptive: AdaptivePolicy | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: SyncScope | None = None,
        clock: Clock | None = None,
    ) -> Self:
        """At most `limit` credits spent per `per`, paced by `strategy`.

        `quota` is a `RefillQuota` or `ResetQuota`; a `ManualQuota` is refused.
        """
        require_int(limit, "GroupConfig.throughput limit", minimum=1)
        duration_seconds(per, "per")
        _check_pacing(
            strategy=strategy,
            minimum_start_spacing=minimum_start_spacing,
            smooth=smooth,
            quota=quota,
        )
        if isinstance(quota, ManualQuota):
            raise ValueError(
                "ManualQuota is not supported for a dynamic group: there is no per-group "
                "adjust_quota to top it up, so its jobs would queue for ever; "
                "use RefillQuota or ResetQuota"
            )
        # Imported here: the scheduler it needs imports this module through `_snapshots`.
        from .._throughput._meter import build_gate

        # Built and thrown away: a config no child could be built from fails here.
        build_gate(
            limit,
            per,
            strategy=strategy,
            now=0.0,
            minimum_start_spacing=minimum_start_spacing,
            smooth=smooth,
            quota=quota,
        )
        return cls._build(
            limit=limit,
            per=per,
            strategy=strategy,
            minimum_start_spacing=minimum_start_spacing,
            smooth=smooth,
            quota=quota,
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
            adaptive=adaptive,
            classify=classify,
            synchronization=synchronization,
            clock=clock,
        )

    @classmethod
    def _build(cls, **values: object) -> Self:
        if values["synchronization"] is not None:
            raise ValueError("synchronization= is not supported for dynamic groups yet")
        if values["adaptive"] is not None:
            require_policy(values["adaptive"])
        _check_queue_options(
            max_queued=values["max_queued"],
            overflow=values["overflow"],
            pre_admission_timeout=values["pre_admission_timeout"],
            queue_wait_timeout=values["queue_wait_timeout"],
            execution_timeout=values["execution_timeout"],
        )
        _check_classify(values["classify"])
        _check_clock(values["clock"])
        config = object.__new__(cls)
        for field in fields(cls):
            object.__setattr__(config, field.name, values[field.name])
        return config
