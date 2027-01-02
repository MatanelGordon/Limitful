"""`RateController`: at most `concurrency` jobs at once, the rest in a bounded queue."""

import functools
import warnings
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager, nullcontext
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, Literal, TypeVar, TypeVarTuple, Unpack, overload

from ._adaptive import AdaptiveCapacityPolicy
from ._adaptive._driver import AdaptiveDriver, build_engine
from ._errors import LimitfulWarning
from ._events import OutcomeClass
from ._options import (
    DEFAULT_MAX_QUEUED,
    JobInfo,
    Overflow,
    ParsedJobOptions,
    RateJobOptions,
    Reject,
    StartEstimate,
    parse_job_options,
    require_int,
)
from ._outcomes import Err, Ok
from ._resource import CloseMode
from ._scheduler import (
    ConcurrencyGate,
    QueueController,
    queue_settings,
    require_function,
    task_name_of,
)
from ._snapshots import RateControllerSnapshot, SyncStatus
from ._synchronization import RATE_CAPABILITIES, SynchronizationScope, require_capabilities
from ._synchronization._driver import ClaimDriver
from ._time import Clock

T = TypeVar("T")
I = TypeVar("I")  # noqa: E741  # the stub's name for the item type of `map`
Ts = TypeVarTuple("Ts")

_REJECT = Reject()  # frozen, so one instance serves every controller


@dataclass(frozen=True, slots=True)
class RateControllerOptions:
    """The configuration a `RateController` was built with."""

    concurrency: int
    max_queued: int
    overflow: Overflow
    pre_admission_timeout: float | timedelta | None
    queue_wait_timeout: float | timedelta | None
    execution_timeout: float | timedelta | None
    graceful_shutdown_period: float | timedelta | None
    adaptive: AdaptiveCapacityPolicy[Any] | None
    classify: Callable[[Exception], OutcomeClass] | None
    synchronization: SynchronizationScope | None
    clock: Clock | None
    name: str | None


class RateController(QueueController):
    """Run at most `concurrency` jobs at once and hold the rest in a bounded queue.

    With `adaptive=`, the policy moves the limit that is enforced, never above
    `concurrency`; `classify` tells it what each failure meant.

    With `synchronization=`, the limit is shared through that scope: a job starts
    only once the scope has granted it, and waits in the queue until then. If the
    backend fails, this controller runs on its share of `concurrency`. The scope's
    provider is borrowed and never closed. With `adaptive=` too, claims still name
    `concurrency`, and the adapted limit holds this process only.

    Do not await `aclose` from inside one of its own jobs: without a grace period
    the drain would wait for that job, which is waiting for the drain.
    """

    def __init__(
        self,
        concurrency: int,
        *,
        max_queued: int = DEFAULT_MAX_QUEUED,
        overflow: Overflow = _REJECT,
        pre_admission_timeout: float | timedelta | None = None,
        queue_wait_timeout: float | timedelta | None = None,
        execution_timeout: float | timedelta | None = None,
        graceful_shutdown_period: float | timedelta | None = None,
        adaptive: AdaptiveCapacityPolicy[Any] | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: SynchronizationScope | None = None,
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        require_int(concurrency, "concurrency", minimum=1)
        settings = queue_settings(
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
        )
        claims = None
        if synchronization is not None:
            require_capabilities(synchronization, RATE_CAPABILITIES, utility="RateController")
            claims = ClaimDriver(synchronization, limit=concurrency)
        engine = build_engine(adaptive, ceiling=concurrency, classify=classify)
        if engine is not None:
            for message in engine.check():
                warnings.warn(message, LimitfulWarning, stacklevel=2)
        self._concurrency = ConcurrencyGate(concurrency if engine is None else engine.effective)
        self._options = RateControllerOptions(
            concurrency=concurrency,
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
            graceful_shutdown_period=graceful_shutdown_period,
            adaptive=adaptive,
            classify=classify,
            synchronization=synchronization,
            clock=clock,
            name=name,
        )
        super().__init__(
            kind="rate-controller",
            name=name,
            clock=clock,
            graceful_shutdown_period=graceful_shutdown_period,
            settings=settings,
            gates=(self._concurrency,) if claims is None else (self._concurrency, claims),
        )
        self._claims = claims
        if claims is not None:
            claims.follow(self._queue, dispatcher=self._dispatcher, hub=self._hub, source=self.name)
        self._adaptive: AdaptiveDriver | None = None
        if engine is not None:
            gate, queue = self._concurrency, self._queue
            self._adaptive = AdaptiveDriver(
                engine,
                dispatcher=self._dispatcher,
                hub=self._hub,
                source=self.name,
                set_limit=self._set_limit,
                utilization=lambda: gate.in_use / gate.limit,
                queued=lambda: queue.queued,
                busy=lambda: not queue.idle,
            )
            self._adaptive.follow(queue)

    def _set_limit(self, limit: int) -> None:
        self._concurrency.limit = limit

    def _begin_close(self, mode: CloseMode) -> None:
        with nullcontext() if self._adaptive is None else self._adaptive.closing():
            super()._begin_close(mode)

    async def _wait_closed(self) -> None:
        await super()._wait_closed()
        if self._claims is not None:
            await self._claims.aclose()

    @property
    def options(self) -> RateControllerOptions:
        """The configuration this controller was built with."""
        return self._options

    async def run(
        self,
        fn: Callable[[*Ts], Awaitable[T]],
        /,
        *args: *Ts,
        **options: Unpack[RateJobOptions],
    ) -> T:
        """Run `fn(*args)` in its turn and return its value.

        The keywords are job options; bind the job's own with `functools.partial`.
        """
        require_function(fn, "run")
        self._bind_loop()
        parsed = self._parse(options, "run")
        return await self._submit(functools.partial(fn, *args), parsed, task_name_of(fn))

    def slot(self, **options: Unpack[RateJobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        """Hold one slot for the `async with` block, which runs in the caller's own task."""
        return self._slot(self._parse(options, "slot"))

    @overload
    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int | None = None,
        capture: Literal[False] = False,
    ) -> AbstractAsyncContextManager[AsyncIterator[T]]: ...

    @overload
    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int | None = None,
        capture: Literal[True],
    ) -> AbstractAsyncContextManager[AsyncIterator[Ok[T] | Err]]: ...

    def map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int | None = None,
        capture: bool = False,
    ) -> AbstractAsyncContextManager[AsyncIterator[T | Ok[T] | Err]]:
        """Run `fn` over `items`, lazily, and yield the results in input order.

        `max_pending` bounds this call's own submissions and defaults to the
        concurrency. Without `capture`, the first failure is raised and the rest
        is cancelled, as on leaving the block early.
        """
        return self._map(
            fn,
            items,
            max_pending=self._options.concurrency if max_pending is None else max_pending,
            capture=capture,
            ceiling=self._options.concurrency + self._options.max_queued,
        )

    def can_start_now(self, **options: Unpack[RateJobOptions]) -> bool:
        """Whether a job submitted now would start at once. Reserves nothing."""
        return self._can_start_now(self._parse(options, "can_start_now"))

    def estimated_start_at(self, **options: Unpack[RateJobOptions]) -> StartEstimate | None:
        """Always `None`: a slot frees when user code ends, so no start time is computable.

        Use `can_start_now` to ask about this moment.
        """
        self._parse(options, "estimated_start_at")
        return None

    def snapshot(self) -> RateControllerSnapshot:
        """Counts and limits at this moment, as a frozen value."""
        queue = self._queue
        limit = self._concurrency.limit
        return RateControllerSnapshot(
            name=self.name,
            state=self._state,
            in_flight=queue.in_flight,
            queued=queue.queued,
            waiting_for_queue=queue.waiting_for_queue,
            max_queued=queue.settings.max_queued,
            totals=queue.totals(),
            synchronization=(
                SyncStatus("local", "healthy", 1, limit)
                if self._claims is None
                else self._claims.status(limit)
            ),
            concurrency=self._options.concurrency,
            effective_concurrency=limit,
        )

    def _parse(self, options: RateJobOptions, method: str) -> ParsedJobOptions:
        return parse_job_options(options, method=method, allow_cost=False, source=self.name)
