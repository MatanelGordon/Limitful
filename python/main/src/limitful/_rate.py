"""`RateController`: at most `concurrency` jobs at once, the rest in a bounded queue."""

import functools
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal, TypeVar, TypeVarTuple, Unpack, overload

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
from ._scheduler import (
    ConcurrencyGate,
    QueueController,
    queue_settings,
    require_function,
    task_name_of,
)
from ._snapshots import RateControllerSnapshot, SyncStatus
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
    clock: Clock | None
    name: str | None


class RateController(QueueController):
    """Run at most `concurrency` jobs at once and hold the rest in a bounded queue.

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
        clock: Clock | None = None,
        name: str | None = None,
    ) -> None:
        self._concurrency = ConcurrencyGate(require_int(concurrency, "concurrency", minimum=1))
        settings = queue_settings(
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
        )
        self._options = RateControllerOptions(
            concurrency=concurrency,
            max_queued=max_queued,
            overflow=overflow,
            pre_admission_timeout=pre_admission_timeout,
            queue_wait_timeout=queue_wait_timeout,
            execution_timeout=execution_timeout,
            graceful_shutdown_period=graceful_shutdown_period,
            clock=clock,
            name=name,
        )
        super().__init__(
            kind="rate-controller",
            name=name,
            clock=clock,
            graceful_shutdown_period=graceful_shutdown_period,
            settings=settings,
            gates=(self._concurrency,),
        )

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
            synchronization=SyncStatus("local", "healthy", 1, limit),
            concurrency=self._options.concurrency,
            effective_concurrency=limit,
        )

    def _parse(self, options: RateJobOptions, method: str) -> ParsedJobOptions:
        return parse_job_options(options, method=method, allow_cost=False, source=self.name)
