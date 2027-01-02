"""`ThroughputController`: at most `limit` credits of work may start per `per`."""

import functools
import warnings
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass, replace
from datetime import timedelta
from typing import Any, Literal, TypeVar, TypeVarTuple, Unpack, overload

from .._adaptive import AdaptiveCapacityPolicy
from .._adaptive._driver import AdaptiveDriver, build_engine
from .._errors import ControllerClosedError, LimitfulWarning, describe
from .._events import OutcomeClass
from .._options import (
    DEFAULT_MAX_QUEUED,
    JobInfo,
    JobOptions,
    Overflow,
    ParsedJobOptions,
    Quota,
    Reject,
    StartEstimate,
    Strategy,
    TokenBucket,
    parse_job_options,
    require_int,
)
from .._outcomes import Err, Ok
from .._resource import CloseMode
from .._scheduler import QueueController, queue_settings, require_function, task_name_of
from .._snapshots import SyncStatus, ThroughputControllerSnapshot
from .._synchronization import (
    THROUGHPUT_CAPABILITIES,
    SynchronizationScope,
    require_capabilities,
)
from .._synchronization._share import LooseShare
from .._time import Clock, resolve_clock
from ._meter import build_gate
from ._metered import MeteredScheduler, require_possible, utilization

T = TypeVar("T")
I = TypeVar("I")  # noqa: E741  # the stub's name for the item type of `map`
Ts = TypeVarTuple("Ts")

_REJECT = Reject()  # frozen, so one instance serves every controller

# The controller that takes each scope's share, by the scope's id. Weak, so that
# nothing is kept alive, and a live controller holds its scope, so that the id
# cannot have passed to another object.
_borrowers: "weakref.WeakValueDictionary[int, ThroughputController]" = weakref.WeakValueDictionary()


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
    synchronization: SynchronizationScope | None
    graceful_shutdown_period: float | timedelta | None
    clock: Clock | None
    name: str | None


class ThroughputController(QueueController):
    """Start at most `limit` credits of work per `per`, by the `strategy` you choose.

    It limits starts, not how many started jobs are still running. Credits are
    spent when a job starts and never come back. With `adaptive=`, the policy
    moves the rate that is enforced, never above `limit`, and never touches the
    quota or a bucket's capacity; `classify` tells it what each failure meant.

    With `synchronization=`, which must be a loose scope that no other open
    `ThroughputController` of this process uses, this process holds its
    share of `limit`: the scope's `local_share` if it has one, else `limit` divided
    by the live instances. With more instances than `limit`, the scope's split
    gives some of them nothing; without one, each starts one job per
    `per * live / limit`. No call is made per job. `quota`, `minimum_start_spacing` and `TokenBucket`
    cannot be divided and are refused with it.

    Do not await `aclose` from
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
        synchronization: SynchronizationScope | None = None,
        clock: Clock | None = None,
        name: str | None = None,
        graceful_shutdown_period: float | timedelta | None = None,
    ) -> None:
        if synchronization is not None:
            _require_loose(synchronization)
            self._require_unshared(synchronization)
            # Each would be held by every instance in full: refuse, never ignore.
            if quota is not None:
                raise ValueError("quota is not supported with synchronization")
            if minimum_start_spacing is not None:
                raise ValueError("minimum_start_spacing is not supported with synchronization")
            _require_divisible(strategy)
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
        engine = build_engine(adaptive, ceiling=limit, classify=classify)
        if engine is not None:
            for message in engine.check():
                warnings.warn(message, LimitfulWarning, stacklevel=2)
            gate.set_effective_limit(time.now(), engine.effective)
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
        # The rate `adaptive=` allows, before the share of a scope is taken.
        self._allowed = limit if engine is None else engine.effective
        self._share = (
            None
            if synchronization is None
            else LooseShare(
                synchronization,
                dispatcher=lambda: self._dispatcher,
                # A fixed window keeps its old limit until the boundary.
                rate=lambda: (min(gate.limit, gate.limit_in_force(time.now())), gate.per),
                next_change=lambda: gate.changes_at(time.now()),
            )
        )
        self._scope = synchronization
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
        if self._share is not None:
            # First, so that the rate follows the membership before it is asked.
            self._metered.gates = (self._share, gate)
            self._share.apply = self._enforce
            self._enforce()
        self._adaptive: AdaptiveDriver | None = None
        if engine is not None:
            queue = self._metered
            self._adaptive = AdaptiveDriver(
                engine,
                dispatcher=self._dispatcher,
                hub=self._hub,
                source=self.name,
                set_limit=self._set_effective_limit,
                utilization=self._utilization,
                queued=lambda: queue.queued,
                busy=lambda: not queue.idle,
            )
            self._adaptive.follow(queue)
        if synchronization is not None:
            # Last, so that a construction that fails leaves the scope free.
            _borrowers[id(synchronization)] = self

    @staticmethod
    def _require_unshared(scope: SynchronizationScope) -> None:
        # Each controller meters the process's whole share, so two would start twice it.
        holder = _borrowers.get(id(scope))
        if holder is not None and holder._state != "closed":
            raise ValueError(
                f"scope {describe(scope.name)} already has an open ThroughputController "
                f"({describe(holder.name)}), and a second one would exceed the shared limit: "
                "use that one for all the work of this scope, or await its aclose() first"
            )

    def _set_effective_limit(self, limit: int) -> None:
        self._allowed = limit
        self._enforce()

    def _enforce(self) -> None:
        limit = self._allowed
        if self._share is not None:
            limit = min(limit, self._share.of())
        if limit != self._gate.effective_limit:
            self._gate.set_effective_limit(self._clock.now(), limit)

    def _utilization(self) -> float:
        return utilization(
            self._gate,
            head_cost=self._metered.head_cost(),
            smooth=self._options.smooth,
            now=self._clock.now(),
        )

    def _begin_close(self, mode: CloseMode) -> None:
        with nullcontext() if self._adaptive is None else self._adaptive.closing():
            super()._begin_close(mode)

    async def _wait_closed(self) -> None:
        await super()._wait_closed()
        if self._share is not None:
            await self._share.aclose()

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

    def slot(self, **options: Unpack[JobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        """Spend `cost` and hold the `async with` block, which runs in the caller's own task.

        The credits are spent when the block is entered and never come back.
        """
        return self._slot(self._parse(options, "slot"))

    @overload
    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int,
        capture: Literal[False] = False,
    ) -> AbstractAsyncContextManager[AsyncIterator[T]]: ...

    @overload
    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int,
        capture: Literal[True],
    ) -> AbstractAsyncContextManager[AsyncIterator[Ok[T] | Err]]: ...

    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int,
        capture: bool = False,
    ) -> AbstractAsyncContextManager[AsyncIterator[T | Ok[T] | Err]]:
        """Run `fn` over `items`, lazily, and yield the results in input order.

        Each item costs 1. `max_pending` bounds this call's own submissions and may
        not exceed `max_queued`. Without `capture`, the first failure is raised and
        the rest is cancelled, as on leaving the block early.
        """
        return self._map(
            fn,
            items,
            max_pending=max_pending,
            capture=capture,
            ceiling=self._queue.settings.max_queued,
        )

    def can_start_now(self, **options: Unpack[JobOptions]) -> bool:
        """Whether a job submitted now would start at once. Reserves nothing."""
        return self._can_start_now(self._possible(options, "can_start_now"))

    def estimated_start_at(self, **options: Unpack[JobOptions]) -> StartEstimate | None:
        """When a job submitted now could start, computed from the limits and the queue.

        `None` when nothing can say, as with a quota only you can replenish, or
        with callers waiting outside a full queue, which the limits do not count.
        """
        parsed = self._possible(options, "estimated_start_at")
        if self._metered.waiting_for_queue:
            return None
        return self._estimated_start_at(parsed)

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
        if self._share is not None and strategy is not None:
            _require_divisible(strategy)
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
        if limit is not None and self._adaptive is not None:
            # The gate holds the old effective rate; the engine says what follows.
            self._adaptive.set_ceiling(limit)
        if self._share is not None:
            if self._adaptive is None:
                self._allowed = self._gate.limit
            self._enforce()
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
        if self._share is not None:
            self._share.refresh()  # a window boundary may have passed with no job
        reading = self._gate.reading(self._clock.now())
        # A change to a fixed window waits for its boundary; until then the old limit holds.
        effective = min(reading.effective_limit, reading.limit_in_force)
        return ThroughputControllerSnapshot(
            name=self.name,
            state=self._state,
            in_flight=queue.in_flight,
            queued=queue.queued,
            waiting_for_queue=queue.waiting_for_queue,
            max_queued=queue.settings.max_queued,
            totals=queue.totals(),
            synchronization=self._sync_status(effective),
            limit=reading.limit,
            per=reading.per,
            effective_limit=effective,
            strategy=reading.strategy,
            available_credits=reading.available_credits,
            next_eligible_in=reading.next_eligible_in,
            quota=reading.quota,
            generation=self._generation,
        )

    def _sync_status(self, effective: int) -> SyncStatus:
        if self._scope is None:
            return SyncStatus("local", "healthy", 1, effective)
        status = self._scope.status()
        share = 0 if self._share is not None and self._share.idle() else effective
        return SyncStatus(status.mode, status.state, status.live_instances, share)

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


def _require_loose(scope: SynchronizationScope) -> None:
    require_capabilities(scope, THROUGHPUT_CAPABILITIES, utility="ThroughputController")
    if scope.status().mode != "loose":
        raise ValueError(
            "ThroughputController supports only a loose synchronization scope: "
            "shared rate claims are not built yet"
        )


def _require_divisible(strategy: Strategy) -> None:
    if isinstance(strategy, TokenBucket):
        raise ValueError(
            "TokenBucket is not supported with synchronization: every instance would burst "
            "to the full capacity"
        )
