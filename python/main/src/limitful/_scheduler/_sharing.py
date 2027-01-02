"""How one wrapper's calls become jobs: one each, de-duplicated, or shared.

Keys belong to the wrapper, not to a queue or a controller: two wrappers never
collide, and a controller with several queues has one set of keys per wrapper
across all of them. Each call names the queue it would be submitted to.

- `deduplicate_by` (D-184) holds a key while its job waits, in the waiting room
  or the queue, and refuses another submission of it. A started job holds none.
- `share_job_by` (D-244) lets a call attach to the queued or running job of its
  key instead of submitting. Nothing is kept once the outcome is out.
"""

import inspect
import uuid
from collections.abc import Awaitable, Callable, Hashable, Mapping
from functools import partial

from .._errors import AlreadyQueuedError
from .._events import CallCoalesced, EventHub
from .._options import ParsedJobOptions
from .._time import Clock
from ._execution import TaskExecution
from ._jobs import Job
from ._scheduler import Scheduler

KeyFunction = Callable[..., Hashable]
Arguments = tuple[tuple[object, ...], Mapping[str, object]]


def _require_key_function(key_of: object, option: str) -> None:
    if key_of is None:
        return
    if not callable(key_of):
        raise TypeError(f"{option}= takes a function, got {type(key_of).__name__}")
    if inspect.iscoroutinefunction(key_of):
        raise TypeError(f"{option}= takes a plain function, not an async one")


def _key(key_of: KeyFunction, arguments: Arguments) -> Hashable:
    args, kwargs = arguments
    key: object = key_of(*args, **kwargs)
    if inspect.isawaitable(key):
        # A new object on every call, so the option would silently do nothing.
        if inspect.iscoroutine(key):
            key.close()
        raise TypeError("a key function must be a plain function that returns the key")
    return key


def _submit(
    scheduler: Scheduler,
    call: Callable[[], Awaitable[object]],
    *,
    controller: str,
    task_name: str,
    on_dequeue: Callable[[], None] | None = None,
) -> Job:
    execution = TaskExecution(call, controller=controller)
    return scheduler.submit(
        execution, ParsedJobOptions(), task_name=task_name, on_dequeue=on_dequeue
    )


class WrappedCalls:
    """One job per call: what a wrapper without a duplicate policy does."""

    def start(
        self,
        scheduler: Scheduler,
        call: Callable[[], Awaitable[object]],
        arguments: Arguments,
        *,
        controller: str,
        task_name: str,
    ) -> tuple[Scheduler, Job]:
        """Submit `call` to `scheduler`, or attach to a job that already does its work.

        The caller must `await owner.join(job)` next, with no `await` in between.
        """
        return scheduler, _submit(scheduler, call, controller=controller, task_name=task_name)

    async def run(
        self,
        scheduler: Scheduler,
        call: Callable[[], Awaitable[object]],
        arguments: Arguments,
        *,
        controller: str,
        task_name: str,
    ) -> object:
        """`start` for a queue that needs no preparation, and return the outcome."""
        owner, job = self.start(
            scheduler, call, arguments, controller=controller, task_name=task_name
        )
        return await owner.join(job)


class _DeduplicatedCalls(WrappedCalls):
    def __init__(self, key_of: KeyFunction) -> None:
        self._key_of = key_of
        self._queued: set[Hashable] = set()

    def start(
        self,
        scheduler: Scheduler,
        call: Callable[[], Awaitable[object]],
        arguments: Arguments,
        *,
        controller: str,
        task_name: str,
    ) -> tuple[Scheduler, Job]:
        key = _key(self._key_of, arguments)
        # A closed queue says it is closed, which matters more than the duplicate.
        if key in self._queued and scheduler.accepting:
            scheduler.refuse(
                task_name,
                uuid.uuid4().hex,
                "already-queued",
                AlreadyQueuedError(key, source=scheduler.source),
            )
        free = partial(self._queued.discard, key)
        owner = key not in self._queued
        self._queued.add(key)  # before submitting: a job that starts at once frees it inside
        try:
            job = _submit(
                scheduler, call, controller=controller, task_name=task_name, on_dequeue=free
            )
        except BaseException:
            if owner:
                free()
            raise
        return scheduler, job


class _SharedCalls(WrappedCalls):
    def __init__(self, key_of: KeyFunction, hub: EventHub, clock: Clock) -> None:
        self._key_of = key_of
        self._hub = hub
        self._clock = clock
        # The job of each key, with the queue that owns it: the caller's may differ.
        self._jobs: dict[Hashable, tuple[Scheduler, Job]] = {}

    def start(
        self,
        scheduler: Scheduler,
        call: Callable[[], Awaitable[object]],
        arguments: Arguments,
        *,
        controller: str,
        task_name: str,
    ) -> tuple[Scheduler, Job]:
        key = _key(self._key_of, arguments)
        shared = self._jobs.get(key)
        if shared is not None and scheduler.accepting and _open(shared[1]):
            owner, job = shared
            if self._hub.has_listeners:
                self._hub.emit(
                    CallCoalesced(owner.source, self._clock.now(), job.id, job.task_name, job.group)
                )
            return owner, job
        job = _submit(scheduler, call, controller=controller, task_name=task_name)
        self._jobs[key] = (scheduler, job)
        job.done.add_done_callback(lambda _: self._forget(key, job))
        return scheduler, job

    def _forget(self, key: Hashable, job: Job) -> None:
        shared = self._jobs.get(key)
        if shared is not None and shared[1] is job:
            del self._jobs[key]


def _open(job: Job) -> bool:
    """Whether another caller may still attach: unanswered, wanted and not being cancelled."""
    return not job.done.done() and job.cancel_reason is None and job.waiters > 0


def wrapped_calls(
    *,
    deduplicate_by: KeyFunction | None,
    share_job_by: KeyFunction | None,
    hub: EventHub,
    clock: Clock,
) -> WrappedCalls:
    """The submission path of one wrapper. Call it once per wrapper: it holds the keys."""
    _require_key_function(deduplicate_by, "deduplicate_by")
    _require_key_function(share_job_by, "share_job_by")
    if deduplicate_by is not None and share_job_by is not None:
        raise ValueError(
            "deduplicate_by= and share_job_by= cannot be combined: "
            "a wrapper has one duplicate policy"
        )
    if deduplicate_by is not None:
        return _DeduplicatedCalls(deduplicate_by)
    if share_job_by is not None:
        return _SharedCalls(share_job_by, hub, clock)
    return WrappedCalls()
