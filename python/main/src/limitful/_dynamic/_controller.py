"""`DynamicGroupController`: a limit per key that is only known when a job arrives.

A submission is three steps: resolve the key, get the group's scheduler through
the table (`_enter`, which creates the group on first use), then one call on
that scheduler. The table decides which groups live; the schedulers decide which
jobs run. Nothing is ever submitted to a scheduler outside `_enter`.
"""

import asyncio
import contextlib
import functools
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Hashable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from typing import Any, ParamSpec, TypeVar, TypeVarTuple, Unpack, cast, overload

from .._errors import (
    ControllerClosedError,
    GroupCapacityReachedError,
    GroupResolutionError,
    describe,
)
from .._events import JobRejected, RejectionReason
from .._groups import GroupConfig, GroupTable, dynamic_key, require_group_by, resolve_dynamic_key
from .._options import (
    JobInfo,
    JobOptions,
    ParsedJobOptions,
    StartEstimate,
    parse_job_options,
    require_int,
)
from .._resource import CloseMode
from .._scheduler import (
    SLOT_TASK_NAME,
    CallerExecution,
    CallerSlot,
    ConcurrencyGate,
    ControllerResource,
    Job,
    Query,
    Scheduler,
    TaskExecution,
    require_function,
    task_name_of,
    wrapped_calls,
)
from .._scheduler._timers import TimerHandle
from .._snapshots import (
    DynamicSnapshot,
    RateControllerSnapshot,
    ThroughputControllerSnapshot,
)
from .._time import Clock
from ._children import Child, Ledger, UnsupportedGroupError, build_child

T = TypeVar("T")
R = TypeVar("R")
P = ParamSpec("P")
Ts = TypeVarTuple("Ts")

# The most groups one turn of the loop evicts: about 5 ms of work.
EXPIRY_SLICE = 1000

_REFUSALS: dict[type[Exception], RejectionReason] = {
    GroupCapacityReachedError: "group-capacity-reached",
    GroupResolutionError: "group-resolution-failed",
    ControllerClosedError: "controller-closed",
}


@dataclass(frozen=True, slots=True)
class DynamicGroupControllerOptions:
    """The configuration a `DynamicGroupController` was built with."""

    configure_group: Callable[[str], GroupConfig]
    idle_time_to_live: float | timedelta
    max_active_groups: int
    global_concurrency: int | None
    clock: Clock | None
    name: str | None
    graceful_shutdown_period: float | timedelta | None


class DynamicGroupController(ControllerResource):
    """A limit per group for keys found at run time, such as tenants, hosts or users.

    A group is configured on its first job and dropped once it has been idle for
    `idle_time_to_live`; a throughput group also stays until its limits have
    recovered, so a returning key gets no fresh allowance early. A group with
    queued or running work is never dropped; at `max_active_groups` the newcomer
    is refused. Do not await `aclose` from
    inside one of its own jobs.
    """

    def __init__(
        self,
        *,
        configure_group: Callable[[str], GroupConfig],
        idle_time_to_live: float | timedelta,
        max_active_groups: int,
        global_concurrency: int | None = None,
        clock: Clock | None = None,
        name: str | None = None,
        graceful_shutdown_period: float | timedelta | None = None,
    ) -> None:
        ceiling: tuple[ConcurrencyGate, ...] = ()
        if global_concurrency is not None:
            limit = require_int(global_concurrency, "global_concurrency", minimum=1)
            ceiling = (ConcurrencyGate(limit),)
        super().__init__(
            kind="dynamic-group-controller",
            name=name,
            clock=clock,
            graceful_shutdown_period=graceful_shutdown_period,
            gates=ceiling,
        )
        self._table: GroupTable[Child] = GroupTable(
            configure_group=configure_group,
            create_child=self._create_child,
            idle_time_to_live=idle_time_to_live,
            max_active_groups=max_active_groups,
            source=self.name,
            hub=self._hub,
            sweep_limit=EXPIRY_SLICE,
        )
        self._options = DynamicGroupControllerOptions(
            configure_group=configure_group,
            idle_time_to_live=idle_time_to_live,
            max_active_groups=max_active_groups,
            global_concurrency=global_concurrency,
            clock=clock,
            name=name,
            graceful_shutdown_period=graceful_shutdown_period,
        )
        self._ledger = Ledger()
        # Calls refused before they reached a group's scheduler, which counts its own.
        self._refused = 0
        self._expiry: TimerHandle | None = None

    @property
    def options(self) -> DynamicGroupControllerOptions:
        """The configuration this controller was built with."""
        return self._options

    # -- submission ---------------------------------------------------------

    async def run(
        self,
        fn: Callable[[*Ts], Awaitable[T]],
        /,
        *args: *Ts,
        group: str,
        **options: Unpack[JobOptions],
    ) -> T:
        """Run `fn(*args)` in its turn under the limit of `group` and return its value.

        The other keywords are job options; bind the job's own with `functools.partial`.
        """
        require_function(fn, "run")
        self._bind_loop()
        parsed = self._parse(options, "run")
        task_name = task_name_of(fn)
        key = self._resolved(
            task_name, parsed.id, functools.partial(dynamic_key, group, source=self.name)
        )
        self._require_accepting(task_name, parsed.id, key)
        call = functools.partial(fn, *args)
        return cast("T", await self._submit(call, key, parsed, "cost" in options, task_name))

    def slot(
        self, *, group: str, **options: Unpack[JobOptions]
    ) -> AbstractAsyncContextManager[JobInfo]:
        """Hold capacity of `group` for the `async with` block, which runs in the caller's task.

        The group is found, or configured, when the block is entered.
        """
        parsed = self._parse(options, "slot")
        has_cost = "cost" in options

        def submit(execution: CallerExecution) -> tuple[Scheduler, Job]:
            self._bind_loop()
            key = self._resolved(
                SLOT_TASK_NAME,
                parsed.id,
                functools.partial(dynamic_key, group, source=self.name),
            )
            self._require_accepting(SLOT_TASK_NAME, parsed.id, key)

            def put(child: Child) -> tuple[Scheduler, Job]:
                child.check_cost(parsed.cost, given=has_cost)
                job = child.scheduler.submit(execution, parsed, task_name=SLOT_TASK_NAME)
                return child.scheduler, job

            return self._enter(key, SLOT_TASK_NAME, parsed.id, put)

        return CallerSlot(submit, controller=self.name)

    # deduplicate_by and share_job_by are exclusive: no overload accepts both.
    @overload
    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        group_by: Callable[P, str],
        name: str | None = None,
        deduplicate_by: Callable[P, Hashable] | None = None,
        share_job_by: None = None,
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        group_by: Callable[P, str],
        name: str | None = None,
        deduplicate_by: None = None,
        share_job_by: Callable[P, Hashable],
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...

    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        group_by: Callable[P, str],
        name: str | None = None,
        deduplicate_by: Callable[P, Hashable] | None = None,
        share_job_by: Callable[P, Hashable] | None = None,
    ) -> Callable[P, Coroutine[Any, Any, T]]:
        """An async function with `fn`'s signature that runs it in the group `group_by` names.

        `deduplicate_by` refuses a call whose key is still queued and `share_job_by`
        attaches a call to the job of its key. Keys are per wrapper, not per group.
        """
        require_function(fn, "wrap")
        require_group_by(group_by)
        if name is not None and not (isinstance(cast("object", name), str) and name):
            raise ValueError(f"wrap() name must be a non-empty string, got {describe(name)}")
        label = name or task_name_of(fn)
        calls = wrapped_calls(
            deduplicate_by=deduplicate_by,
            share_job_by=share_job_by,
            hub=self._hub,
            clock=self._clock,
        )

        @functools.wraps(fn)
        async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
            self._bind_loop()
            self._require_accepting(label, None, None)
            resolve = functools.partial(
                resolve_dynamic_key, group_by, args, kwargs, source=self.name
            )
            key = self._resolved(label, None, resolve)
            call = functools.partial(fn, *args, **kwargs)

            def put(child: Child) -> tuple[Scheduler, Job]:
                return calls.start(
                    child.scheduler, call, (args, kwargs), controller=self.name, task_name=label
                )

            owner, job = self._enter(key, label, None, put)
            return cast("T", await owner.join(job))  # no await since `start`

        return wrapper

    async def _submit(
        self,
        call: Callable[[], Awaitable[object]],
        key: str,
        options: ParsedJobOptions,
        has_cost: bool,
        task_name: str,
    ) -> object:
        def put(child: Child) -> tuple[Scheduler, Job]:
            child.check_cost(options.cost, given=has_cost)
            execution = TaskExecution(call, controller=self.name)
            return child.scheduler, child.scheduler.submit(execution, options, task_name=task_name)

        scheduler, job = self._enter(key, task_name, options.id, put)
        return await scheduler.join(job)  # no await since `submit`, as `join` requires

    def _enter(self, key: str, task_name: str, job_id: str | None, into: Callable[[Child], R]) -> R:
        """Get or create the group of `key` and hand it to `into`, as one synchronous step.

        `into` must leave the group busy before it returns, or it may be evicted.
        """
        entered: Child | None = None

        def hold(child: Child) -> R:
            nonlocal entered
            entered = child
            self._ledger.touch(child)
            return into(child)

        try:
            return self._table.submit(key, self._clock.now(), hold)
        except (GroupCapacityReachedError, GroupResolutionError, ControllerClosedError) as error:
            if entered is None:  # refused by the table: a scheduler announces its own
                self._refuse(task_name, job_id, key, _REFUSALS[type(error)])
                if isinstance(error.__cause__, UnsupportedGroupError):
                    raise ValueError(str(error.__cause__)) from None
            raise
        finally:
            if entered is not None:
                self._ledger.settle(entered)
            self._arm_expiry()

    def _resolved(self, task_name: str, job_id: str | None, resolve: Callable[[], str]) -> str:
        try:
            return resolve()
        except GroupResolutionError:
            self._refuse(task_name, job_id, None, "group-resolution-failed")
            raise

    def _require_accepting(self, task_name: str, job_id: str | None, key: str | None) -> None:
        # Checked before `group_by`: no user code runs for a call that cannot be accepted.
        if self._state != "running":
            self._refuse(task_name, job_id, key, "controller-closed")
            raise ControllerClosedError(source=self.name)

    def _refuse(
        self, task_name: str, job_id: str | None, key: str | None, reason: RejectionReason
    ) -> None:
        self._refused += 1
        if self._hub.has_listeners:
            self._hub.emit(
                JobRejected(
                    self.name,
                    self._clock.now(),
                    job_id or uuid.uuid4().hex,
                    task_name,
                    key,
                    reason,
                )
            )

    def _parse(self, options: JobOptions, method: str) -> ParsedJobOptions:
        return parse_job_options(options, method=method, allow_cost=True, source=self.name)

    # -- group lifetime -----------------------------------------------------

    def _create_child(self, key: str, config: GroupConfig) -> Child:
        return build_child(
            config,
            key=key,
            dispatcher=self._dispatcher,
            hub=self._hub,
            source=self.name,
            on_idle=functools.partial(self._group_idle, key),
            retire=self._retire,
        )

    def _group_idle(self, key: str) -> None:
        # The scheduler's own signal: a caller can be answered while its job still runs.
        child = self._table.get(key)
        if child is not None:
            self._ledger.settle(child)
        self._table.observe(key, self._clock.now())
        self._arm_expiry()

    def _retire(self, child: Child) -> None:
        self._dispatcher.detach(child.scheduler)
        self._ledger.settle(child)

    def _arm_expiry(self) -> None:
        # An armed timer may be early; it then arms the next one. It is replaced when
        # a group that is kept for less time expires before it. After a full slice the
        # next time is already past, and the timer fires again on the next turn.
        if (at := self._table.next_expiry()) is None:
            return
        if self._expiry is not None:
            if self._expiry.when <= at:
                return
            self._expiry.cancel()
        self._expiry = self._dispatcher.timers.call_at(at, self._expire)

    def _expire(self) -> None:
        self._expiry = None
        try:
            self._table.expire(self._clock.now())
        finally:
            self._arm_expiry()

    # -- reading ------------------------------------------------------------

    def can_start_now(self, group: str, **options: Unpack[JobOptions]) -> bool:
        """Whether a job of `group` submitted now would start at once.

        It reserves nothing and never configures a group.
        """
        parsed = self._parse(options, "can_start_now")
        key = dynamic_key(group, source=self.name)
        child = self._table.get(key)
        if child is not None:
            child.check_cost(parsed.cost, given="cost" in options)
        if self._state != "running":
            return False
        query = Query(parsed.cost, parsed.priority)
        if child is not None:
            return child.scheduler.can_start_now(query)
        now = self._clock.now()
        return self._table.can_admit(key, now) and all(
            gate.check(query, now) is None for gate in self._dispatcher.gates
        )

    def estimated_start_at(self, group: str, **options: Unpack[JobOptions]) -> StartEstimate | None:
        """When a job of a live throughput group submitted now could start.

        `None` for a rate group, whose slots free when user code ends, and for a
        group that does not exist: asking never configures one.
        """
        parsed = self._parse(options, "estimated_start_at")
        child = self._table.get(dynamic_key(group, source=self.name))
        if child is None:
            return None
        child.check_cost(parsed.cost, given="cost" in options)
        return child.estimated_start_at(parsed, self._clock.now())

    def snapshot(self) -> DynamicSnapshot:
        """Group counts now, and the job counts of every group there has been."""
        groups = self._table.snapshot(global_concurrency=self._options.global_concurrency)
        return DynamicSnapshot(
            active_groups=groups.active_groups,
            rate_groups=groups.rate_groups,
            throughput_groups=groups.throughput_groups,
            high_water_mark=groups.high_water_mark,
            evictions=groups.evictions,
            refusals=groups.refusals,
            aggregate_exposure=groups.aggregate_exposure,
            totals=self._ledger.totals(refused=self._refused),
        )

    def group_snapshot(
        self, group: str
    ) -> RateControllerSnapshot | ThroughputControllerSnapshot | None:
        """One live group's counts and limit, or `None`. Looking does not count as a use."""
        child = self._table.get(dynamic_key(group, source=self.name))
        return None if child is None else child.snapshot(self.name, self._state)

    # -- shutdown -----------------------------------------------------------

    def _schedulers(self) -> list[Scheduler]:
        return [child.scheduler for _, child in self._table.children()]

    def _begin_close(self, mode: CloseMode) -> None:
        self._table.close()
        if self._expiry is not None:
            self._expiry.cancel()
            self._expiry = None
        with contextlib.ExitStack() as closing:
            for _, child in self._table.children():
                if child.driver is not None:
                    closing.enter_context(child.driver.closing())
            super()._begin_close(mode)

    async def _wait_closed(self) -> None:
        # An eager task factory runs this inside whatever asked for the shutdown, which
        # may be a submission still holding its group. Let that finish first.
        await asyncio.sleep(0)
        await super()._wait_closed()
        self._table.dispose()
