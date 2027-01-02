"""`GroupedRateController`: static groups, each with its own limit and queue, under one ceiling.

Every group is one `Scheduler` on the controller's dispatcher with its own
concurrency gate, and the global ceiling, when set, is the dispatcher's shared
gate. The pump commits both in one synchronous step, so a job holds both slots
or neither, and it skips a group whose own gate is full.

A submission is two steps: `_route` picks the group's `Scheduler` (or refuses),
then one call hands the job to that scheduler.
"""

import functools
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Hashable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from types import MappingProxyType
from typing import Any, Never, ParamSpec, TypeVar, TypeVarTuple, Unpack, cast, overload

from ._errors import ControllerClosedError, RejectedError, UnmatchedGroupError, describe
from ._events import JobRejected, RejectionReason
from ._groups import Group, require_group_by, route_static, static_groups
from ._options import (
    JobInfo,
    ParsedJobOptions,
    RateJobOptions,
    StartEstimate,
    parse_job_options,
    require_int,
)
from ._scheduler import (
    SLOT_TASK_NAME,
    CallerExecution,
    CallerSlot,
    ConcurrencyGate,
    ControllerResource,
    Job,
    Query,
    Scheduler,
    TaskExecution,
    queue_settings,
    require_function,
    task_name_of,
    wrapped_calls,
)
from ._snapshots import GroupedSnapshot, RateControllerSnapshot, SyncStatus
from ._synchronization import GROUPED_CAPABILITIES, SynchronizationScope, require_capabilities
from ._synchronization._driver import ClaimDriver, Siblings
from ._time import Clock

T = TypeVar("T")
P = ParamSpec("P")
Ts = TypeVarTuple("Ts")


@dataclass(frozen=True, slots=True)
class GroupedRateControllerOptions:
    """The configuration a `GroupedRateController` was built with."""

    groups: Mapping[str, Group]
    default_group: str | None
    global_concurrency: int | None
    synchronization: SynchronizationScope | None
    clock: Clock | None
    name: str | None
    graceful_shutdown_period: float | timedelta | None


class GroupedRateController(ControllerResource):
    """A fixed set of groups, each with its own concurrency limit and bounded queue.

    With `global_concurrency`, the groups also share that ceiling, and a free
    global slot goes to the group whose queued work has waited longest. A job's
    priority orders it inside its own group.

    With `synchronization=`, the limits are shared through that scope: a job
    starts only once the scope has granted it a place in its group and under the
    ceiling, and waits in its queue until then. If the backend fails, this
    controller runs on its share of both. The scope's provider is borrowed and
    never closed.

    Do not await `aclose` from inside one of its own jobs: without a grace period
    the drain would wait for that job, which is waiting for the drain.
    """

    def __init__(
        self,
        *,
        groups: Mapping[str, Group],
        default_group: str | None = None,
        global_concurrency: int | None = None,
        synchronization: SynchronizationScope | None = None,
        clock: Clock | None = None,
        name: str | None = None,
        graceful_shutdown_period: float | timedelta | None = None,
    ) -> None:
        declared = static_groups(groups, default_group=default_group)
        ceiling = (
            None
            if global_concurrency is None
            else ConcurrencyGate(require_int(global_concurrency, "global_concurrency", minimum=1))
        )
        claims: dict[str, ClaimDriver] = {}
        if synchronization is not None:
            require_capabilities(
                synchronization, GROUPED_CAPABILITIES, utility="GroupedRateController"
            )
            # One driver per group: a group the scope refuses must not stall the others.
            siblings = Siblings()
            claims = {
                key: ClaimDriver(
                    synchronization,
                    limit=group.concurrency,
                    group=key,
                    global_limit=global_concurrency,
                    running=self._running_under_ceiling,
                    siblings=siblings,
                )
                for key, group in declared.items()
            }
        self._claims = claims
        super().__init__(
            kind="grouped-rate-controller",
            name=name,
            clock=clock,
            graceful_shutdown_period=graceful_shutdown_period,
            gates=() if ceiling is None else (ceiling,),
        )
        self._ceiling = ceiling
        self._default_group = (
            None
            if default_group is None
            else route_static(default_group, declared, default_group=None, source=self.name)
        )
        self._limits = {key: ConcurrencyGate(group.concurrency) for key, group in declared.items()}
        self._queues = {key: self._queue_for(key, group) for key, group in declared.items()}
        for key, driver in claims.items():
            driver.follow(
                self._queues[key], dispatcher=self._dispatcher, hub=self._hub, source=self.name
            )
        self._options = GroupedRateControllerOptions(
            groups=declared,
            default_group=self._default_group,
            global_concurrency=global_concurrency,
            synchronization=synchronization,
            clock=clock,
            name=name,
            graceful_shutdown_period=graceful_shutdown_period,
        )

    def _queue_for(self, key: str, group: Group) -> Scheduler:
        settings = queue_settings(
            max_queued=group.max_queued,
            overflow=group.overflow,
            pre_admission_timeout=group.pre_admission_timeout,
            queue_wait_timeout=group.queue_wait_timeout,
            execution_timeout=group.execution_timeout,
        )
        claims = self._claims.get(key)
        return Scheduler(
            self._dispatcher,
            self._hub,
            settings,
            source=self.name,
            gates=(self._limits[key],) if claims is None else (self._limits[key], claims),
            group=key,
        )

    def _running_under_ceiling(self) -> int:
        return sum(queue.in_flight for queue in self._queues.values())

    async def _wait_closed(self) -> None:
        await super()._wait_closed()
        for claims in self._claims.values():
            await claims.aclose()

    def _schedulers(self) -> Sequence[Scheduler]:
        return tuple(self._queues.values())

    @property
    def options(self) -> GroupedRateControllerOptions:
        """The configuration this controller was built with."""
        return self._options

    async def run(
        self,
        fn: Callable[[*Ts], Awaitable[T]],
        /,
        *args: *Ts,
        group: str,
        **options: Unpack[RateJobOptions],
    ) -> T:
        """Run `fn(*args)` in the turn of `group` and return its value.

        The other keywords are job options; bind the job's own with
        `functools.partial`.
        """
        require_function(fn, "run")
        self._bind_loop()
        parsed = self._parse(options, "run")
        label = task_name_of(fn)
        queue = self._route(group, parsed, label)
        return await self._submit(queue, functools.partial(fn, *args), parsed, label)

    def slot(
        self, *, group: str, **options: Unpack[RateJobOptions]
    ) -> AbstractAsyncContextManager[JobInfo]:
        """Hold one slot of `group` for the `async with` block, which runs in the caller's task."""
        parsed = self._parse(options, "slot")

        def submit(execution: CallerExecution) -> tuple[Scheduler, Job]:
            self._bind_loop()
            queue = self._route(group, parsed, SLOT_TASK_NAME)
            return queue, queue.submit(execution, parsed, task_name=SLOT_TASK_NAME)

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

        `group_by` receives the call's own arguments, and so do `deduplicate_by`,
        which refuses a call whose key is still queued, and `share_job_by`, which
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
            queue = self._route(group_by(*args, **kwargs), ParsedJobOptions(), label)
            call = functools.partial(fn, *args, **kwargs)
            outcome = await calls.run(
                queue, call, (args, kwargs), controller=self.name, task_name=label
            )
            return cast("T", outcome)

        return wrapper

    def can_start_now(self, group: str, **options: Unpack[RateJobOptions]) -> bool:
        """Whether a job submitted to `group` now would start at once. Reserves nothing."""
        parsed = self._parse(options, "can_start_now")
        queue = self._queue_named(group)
        return self._state == "running" and queue.can_start_now(Query(parsed.cost, parsed.priority))

    def estimated_start_at(
        self, group: str, **options: Unpack[RateJobOptions]
    ) -> StartEstimate | None:
        """Always `None`: a slot frees when user code ends, so no start time is computable.

        Use `can_start_now` to ask about this moment.
        """
        self._parse(options, "estimated_start_at")
        self._queue_named(group)
        return None

    def snapshot(self) -> GroupedSnapshot:
        """Counts and limits of every group at this moment, as a frozen value."""
        groups = {key: self._group_snapshot(key) for key in self._queues}
        return GroupedSnapshot(
            groups=MappingProxyType(groups),
            in_flight=sum(group.in_flight for group in groups.values()),
            global_concurrency=None if self._ceiling is None else self._ceiling.limit,
        )

    def _group_snapshot(self, key: str) -> RateControllerSnapshot:
        queue = self._queues[key]
        limit = self._limits[key].limit
        claims = self._claims.get(key)
        return RateControllerSnapshot(
            name=self.name,
            state=self._state,
            in_flight=queue.in_flight,
            queued=queue.queued,
            waiting_for_queue=queue.waiting_for_queue,
            max_queued=queue.settings.max_queued,
            totals=queue.totals(),
            synchronization=(
                SyncStatus("local", "healthy", 1, limit) if claims is None else claims.status(limit)
            ),
            concurrency=self._options.groups[key].concurrency,
            effective_concurrency=limit,
        )

    # -- routing and submission ---------------------------------------------

    def _queue_named(self, group: object) -> Scheduler:
        """The queue of `group` or of the default group; `UnmatchedGroupError` without one."""
        key = route_static(group, self._queues, default_group=self._default_group, source=self.name)
        return self._queues[key]

    def _route(self, group: object, options: ParsedJobOptions, task_name: str) -> Scheduler:
        """The queue that takes a submission for `group`, or its announced refusal.

        The state is checked here, not only by the scheduler: a listener can submit
        while shutdown is still closing the other groups one by one.
        """
        try:
            queue = self._queue_named(group)
        except UnmatchedGroupError as unmatched:
            if self._state == "running":
                self._refuse_unrouted(task_name, options, "unmatched-group", unmatched)
            closed = ControllerClosedError(source=self.name)
            self._refuse_unrouted(task_name, options, "controller-closed", closed)
        if self._state != "running":
            queue.refuse(
                task_name,
                options.id or uuid.uuid4().hex,
                "controller-closed",
                ControllerClosedError(source=self.name),
            )
        return queue

    def _refuse_unrouted(
        self,
        task_name: str,
        options: ParsedJobOptions,
        reason: RejectionReason,
        error: RejectedError,
    ) -> Never:
        # The unmatched name is caller input, so it is not used as the event's group.
        if self._hub.has_listeners:
            job_id = options.id or uuid.uuid4().hex
            self._hub.emit(
                JobRejected(self.name, self._clock.now(), job_id, task_name, None, reason)
            )
        raise error

    async def _submit(
        self,
        queue: Scheduler,
        call: Callable[[], Awaitable[T]],
        options: ParsedJobOptions,
        task_name: str,
    ) -> T:
        execution = TaskExecution(call, controller=self.name)
        job = queue.submit(execution, options, task_name=task_name)
        return cast("T", await queue.join(job))

    def _parse(self, options: RateJobOptions, method: str) -> ParsedJobOptions:
        return parse_job_options(options, method=method, allow_cost=False, source=self.name)
