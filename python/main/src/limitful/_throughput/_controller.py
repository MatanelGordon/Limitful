"""`ThroughputController`: at most `limit` credits of work may start per `per`."""

import functools
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any, TypeVar, TypeVarTuple, Unpack

from .._adaptive import AdaptiveCapacityPolicy
from .._errors import ControllerClosedError
from .._events import OutcomeClass
from .._options import (
    DEFAULT_MAX_QUEUED,
    JobOptions,
    Overflow,
    ParsedJobOptions,
    Quota,
    Reject,
    StartEstimate,
    Strategy,
    parse_job_options,
    require_int,
)
from .._scheduler import QueueController, queue_settings, require_function, task_name_of
from .._snapshots import SyncStatus, ThroughputControllerSnapshot
from .._time import Clock, resolve_clock
from ._meter import build_gate
from ._metered import MeteredScheduler, require_possible

T = TypeVar("T")
Ts = TypeVarTuple("Ts")

_REJECT = Reject()  # frozen, so one instance serves every controller


@dataclass(frozen=True, slots=True)
class ThroughputControllerOptions:
    """The configuration a `ThroughputController` was built with."""

    limit: int
    per: float | timedelta
    strategy: Strategy
    max_queued: int
    overflow: Overflow
    pre_admission_timeout: float | timedelta | None
    queue_wait_timeout: float | timedelta | None
    execution_timeout: float | timedelta | None
    minimum_start_spacing: float | timedelta | None
    smooth: bool
    quota: Quota | None
    adaptive: AdaptiveCapacityPolicy[Any] | None
    classify: Callable[[Exception], OutcomeClass] | None
    synchronization: object | None
    graceful_shutdown_period: float | timedelta | None
    clock: Clock | None
    name: str | None


class ThroughputController(QueueController):
    """Start at most `limit` credits of work per `per`, by the `strategy` you choose.

    It limits starts, not how many started jobs are still running. Credits are
    spent when a job starts and never come back. Do not await `aclose` from
    inside one of its own jobs: without a grace period the drain would wait for
    that job, which is waiting for the drain.
    """

    def __init__(
        self,
        limit: int,
        per: float | timedelta,
        *,
        strategy: Strategy,
        max_queued: int = DEFAULT_MAX_QUEUED,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: float | timedelta | None = None,
        queue_wait_timeout: float | timedelta | None = None,
        execution_timeout: float | timedelta | None = None,
        minimum_start_spacing: float | timedelta | None = None,
        smooth: bool = False,
        quota: Quota | None = None,
        adaptive: AdaptiveCapacityPolicy[Any] | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: object | None = None,
        clock: Clock | None = None,
        name: str | None = None,
        graceful_shutdown_period: float | timedelta | None = None,
    ) -> None:
        for option, value in (
            ("adaptive", adaptive),
            ("classify", classify),
            ("synchronization", synchronization),
        ):
            if value is not None:
                # Accepting it would let a caller rely on a limit nothing enforces.
                raise ValueError(f"{option} is not supported for ThroughputController yet")
        settings = queue_settings(
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
        )
        time = resolve_clock(clock)
        # Windows, quota boundaries and a bucket's refill count from here.
        gate = build_gate(
            limit,
            per,
            strategy=strategy,
            now=time.now(),
            minimum_start_spacing=minimum_start_spacing,
            smooth=smooth,
            quota=quota,
        )
        self._options = ThroughputControllerOptions(
            limit=limit,
            per=per,
            strategy=strategy,
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
            minimum_start_spacing=minimum_start_spacing,
            smooth=smooth,
            quota=quota,
            adaptive=adaptive,
            classify=classify,
            synchronization=synchronization,
            graceful_shutdown_period=graceful_shutdown_period,
            clock=clock,
            name=name,
        )
        self._gate = gate
        self._generation = 0
        super().__init__(
            kind="throughput-controller",
            name=name,
            clock=time,
            graceful_shutdown_period=graceful_shutdown_period,
            settings=settings,
            gates=(gate,),
        )
        # The base's queue has seen no job yet; ours takes its place.
        self._dispatcher.detach(self._queue)
        self._metered = MeteredScheduler(
            self._dispatcher, self._hub, settings, source=self.name, gate=gate
        )
        self._queue = self._metered

    @property
    def options(self) -> ThroughputControllerOptions:
        """The configuration this controller was built with; `snapshot` has the current one."""
        return self._options

    async def run(
        self,
        fn: Callable[[*Ts], Awaitable[T]],
        /,
        *args: *Ts,
        **options: Unpack[JobOptions],
    ) -> T:
        """Run `fn(*args)` once its `cost` may start, and return its value.

        The keywords are job options; bind the job's own with `functools.partial`.
        """
        require_function(fn, "run")
        self._bind_loop()
        parsed = self._parse(options, "run")
        return await self._submit(functools.partial(fn, *args), parsed, task_name_of(fn))

    def can_start_now(self, **options: Unpack[JobOptions]) -> bool:
        """Whether a job submitted now would start at once. Reserves nothing."""
        return self._can_start_now(self._possible(options, "can_start_now"))

    def estimated_start_at(self, **options: Unpack[JobOptions]) -> StartEstimate | None:
        """When a job submitted now could start, computed from the limits and the queue.

        `None` when nothing can say, as with a quota only you can replenish.
        """
        return self._estimated_start_at(self._possible(options, "estimated_start_at"))

    async def update(
        self,
        *,
        limit: int | None = None,
        per: float | timedelta | None = None,
        strategy: Strategy | None = None,
        max_queued: int | None = None,
        expected_generation: int | None = None,
    ) -> int:
        """Change the configuration all at once and return the new generation.

        Nothing changes if any part is invalid, if it would strand a queued job,
        or if `expected_generation` is stale. A fixed window changes at its next
        boundary. No started job is revoked and no credit is created.
        """
        self._require_open()
        if expected_generation is not None:
            require_int(expected_generation, "expected_generation", minimum=0)
            if expected_generation != self._generation:
                raise ValueError(
                    f"stale expected_generation {expected_generation}: the configuration is "
                    f"at generation {self._generation}"
                )
        if limit is None and per is None and strategy is None and max_queued is None:
            return self._generation
        settings = self._queue.settings
        if max_queued is not None:
            bound = require_int(max_queued, "max_queued", minimum=1)
            settings = replace(settings, max_queued=bound)
        # The gate validates before it changes anything, and nothing after it can fail.
        self._gate.update(
            self._clock.now(),
            limit=limit,
            per=per,
            strategy=strategy,
            largest_queued_cost=self._metered.largest_pending_cost(),
        )
        self._queue.settings = settings
        self._generation += 1
        generation = self._generation
        self._dispatcher.pump()
        return generation

    async def adjust_quota(self, delta: int) -> int:
        """Add `delta` credits to the quota, kept within zero and its capacity.

        Returns the balance the adjustment left. `ValueError` without a quota.
        """
        self._require_open()
        balance = self._gate.adjust_quota(delta, now=self._clock.now())
        self._dispatcher.pump()
        return balance

    def snapshot(self) -> ThroughputControllerSnapshot:
        """Counts, limits and balances at this moment, as a frozen value."""
        queue = self._queue
        reading = self._gate.reading(self._clock.now())
        # A change to a fixed window waits for its boundary; until then the old limit holds.
        effective = reading.limit_in_force
        return ThroughputControllerSnapshot(
            name=self.name,
            state=self._state,
            in_flight=queue.in_flight,
            queued=queue.queued,
            waiting_for_queue=queue.waiting_for_queue,
            max_queued=queue.settings.max_queued,
            totals=queue.totals(),
            synchronization=SyncStatus("local", "healthy", 1, effective),
            limit=reading.limit,
            per=reading.per,
            effective_limit=effective,
            strategy=reading.strategy,
            available_credits=reading.available_credits,
            next_eligible_in=reading.next_eligible_in,
            quota=reading.quota,
            generation=self._generation,
        )

    def _require_open(self) -> None:
        self._bind_loop()
        # A drain may still need a faster rate or more quota to finish.
        if self._state == "closed":
            raise ControllerClosedError(source=self.name)

    def _parse(self, options: JobOptions, method: str) -> ParsedJobOptions:
        return parse_job_options(options, method=method, allow_cost=True, source=self.name)

    def _possible(self, options: JobOptions, method: str) -> ParsedJobOptions:
        parsed = self._parse(options, method)
        require_possible(self._gate, parsed.cost, source=self.name)
        return parsed
