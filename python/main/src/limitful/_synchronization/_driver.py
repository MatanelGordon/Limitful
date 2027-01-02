"""What a controller does with a synchronization scope. Read the package docstring first.

`ClaimDriver` is both a gate and the queue's `starter`, which is how one claim at
a time is made, for the job at the head:

    claims = ClaimDriver(scope, limit=n)
    ...gates=(concurrency, claims)...
    claims.follow(scheduler, dispatcher=..., hub=..., source=...)
    await claims.aclose()          # after the jobs have ended

The gate is closed while a claim is in flight and after a refusal. A claim goes
back when the gate's own `release` or `cancel` runs, so every way a job can end
is covered once.

Not imported by the package, which the scheduler itself imports through.
"""

import asyncio
import itertools
import uuid
from collections.abc import Callable, Coroutine, Sequence
from typing import Any

from .._errors import ControllerClosedError
from .._events import EventHub, SynchronizationDegraded, SynchronizationRecovered
from .._options import context_without_job
from .._scheduler import Blocked, Dispatcher, Request, Scheduler
from .._scheduler._jobs import Job, JobState
from .._scheduler._timers import TimerHandle
from .._snapshots import SyncStatus
from ._share import report_watch_failure, reported_share
from ._types import (
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    SynchronizationClaim,
    SynchronizationScope,
)

# One controller that claims again at once takes every slot from the others.
_TURNS_AFTER_RELEASE = 3
# Between attempts while nothing will signal: an outage, or a failing `wait_changed`.
_BACKOFF = 1.0
# Claims waiting to be given back: re-sent after `_BACKOFF`, doubling up to this,
_LONGEST_RESEND = 60.0
# so many at a time, and no more than this kept. Their leases end the oldest.
_RESENT_AT_ONCE = 8
_KEPT = 100


class Siblings:
    """What the drivers of one controller share: each other, and the releases still out.

    A slot that any of them gives back may be the one another waits for.
    """

    def __init__(self) -> None:
        self.drivers: list[ClaimDriver] = []
        self.releasing: set[asyncio.Task[object]] = set()


class ClaimDriver:
    """Claim before each launch, release once, and run on a local share in an outage.

    A grouped controller has one per group: the claim then names `group` and
    `global_limit`, and `running` counts what runs under that ceiling in all groups.
    """

    def __init__(
        self,
        scope: SynchronizationScope,
        *,
        limit: int,
        group: str | None = None,
        global_limit: int | None = None,
        running: Callable[[], int] | None = None,
        siblings: Siblings | None = None,
    ) -> None:
        self._siblings = Siblings() if siblings is None else siblings
        self._scope = scope
        self._limit = limit
        self._group = group
        self._global_limit = global_limit
        self._running = running
        self._incarnation = uuid.uuid4().hex
        self._reservations = itertools.count(1)
        self._claiming = False
        # Refused: closed until a change, a time, or (in an outage) one of our jobs ends.
        self._blocked = False
        self._locally = False
        self._signalled = False
        self._retry: TimerHandle | None = None
        self._held: dict[Request, GrantedClaim] = {}
        # Jobs whose claim never answered, and such claims waiting for the backend.
        self._uncertain: set[Request] = set()
        self._unreconciled: list[GrantedClaim] = []
        # The next look at them, so that an idle controller gives them back too.
        self._resend: TimerHandle | None = None
        self._delay = _BACKOFF
        self._closing = False
        # Claims and releases. Nothing here cancels them.
        self._tasks: set[asyncio.Task[object]] = set()
        self._releasing = self._siblings.releasing  # awaited before any sibling claims
        self._released = False
        self._watcher: asyncio.Task[None] | None = None
        self._degraded_since: float | None = None
        # Whether a failed `wait_changed` was already reported, until it recovers.
        self._watch_reported = False

    def follow(
        self, queue: Scheduler, *, dispatcher: Dispatcher, hub: EventHub, source: str
    ) -> None:
        """Take the queue's reserved jobs; `self` must already be one of its gates."""
        self._queue = queue
        self._dispatcher = dispatcher
        self._clock = dispatcher.clock
        self._hub = hub
        self._source = source
        self._siblings.drivers.append(self)
        queue.starter = self._start

    # -- the gate ---------------------------------------------------------------

    def check(self, request: Request, now: float) -> Blocked | None:
        return Blocked() if self._claiming or self._blocked else None

    def commit(self, request: Request, now: float) -> None:
        pass  # the claim is made by `_start`, which follows at once

    def release(self, request: Request) -> None:
        self._give_back(request)
        # A local share has room again, maybe the ceiling's, which the siblings
        # wait for too. All are looked at by the caller's pump, so the one that
        # waited longest goes first and not the one that has just ended a job.
        for driver in self._siblings.drivers:
            if driver._blocked and driver._locally:
                driver._open()
                self._dispatcher.touch(driver._queue)

    def cancel(self, request: Request) -> None:
        self._give_back(request)

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        return now  # a lower bound; what other instances hold cannot be known

    # -- what can be read -------------------------------------------------------

    def status(self, limit: int) -> SyncStatus:
        """The scope's status, with the share enforced here out of `limit`."""
        status = self._scope.status()
        state = status.state if self._degraded_since is None else "degraded"
        own = reported_share(self._scope, self._limit) if status.mode == "loose" else None
        if own is not None:
            share = min(limit, own)  # the scope's split, which may give this one nothing
        elif state == "healthy" and status.mode != "loose":
            share = limit
        else:
            share = min(limit, self._share(status.live_instances))
        return SyncStatus(status.mode, state, status.live_instances, share)

    async def aclose(self) -> None:
        """Wait for every claim and release, then stop watching. Never closes the provider."""
        self._closing = True
        self._disarm()
        await self._drain()
        if self._unreconciled and self._scope.status().state == "healthy":
            self._reconcile()
            await self._drain()
        if self._watcher is not None:
            self._watcher.cancel()
            await asyncio.wait((self._watcher,))

    # -- claiming ---------------------------------------------------------------

    def _start(self, job: Job) -> None:
        self._claiming = True
        self._spawn(self._claim(job), self._tasks)

    async def _claim(self, job: Job) -> None:
        await asyncio.sleep(0)  # never inside the pump, whatever the task factory
        if self._releasing:
            await asyncio.wait(set(self._releasing))
        if self._released:
            self._released = False
            for _ in range(_TURNS_AFTER_RELEASE):
                await asyncio.sleep(0)
        if self._watcher is None or self._watcher.done():
            self._watcher = asyncio.get_running_loop().create_task(
                self._watch(), context=context_without_job()
            )
            await asyncio.sleep(0)  # it registers before the claim is made
        if job.state is not JobState.RESERVED:
            self._claiming = False
            self._dispatcher.pump()
            return
        identity = ClaimIdentity(
            scope=self._scope.name,
            instance_incarnation=self._incarnation,
            controller=self._source,
            job_id=job.id,
            reservation=next(self._reservations),
        )
        self._signalled = False
        try:
            answer = await self._scope.claim(
                SynchronizationClaim(
                    identity=identity,
                    limit=self._limit,
                    group=self._group,
                    global_limit=self._global_limit,
                )
            )
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            self._outage(job, identity, error)
        except Exception as error:
            # A closed provider or a wiring mistake: running on would ignore the limit.
            # Only `ValueError` itself says so: a subclass, as a decode error is, means
            # the reply could not be read.
            if isinstance(error, ControllerClosedError) or type(error) is ValueError:
                self._claiming = False
                self._queue.fail_reserved(job, error)
            else:
                self._outage(job, identity, error)
        else:
            self._recover()
            if isinstance(answer, DeniedClaim):
                self._denied(job, answer)
            else:
                self._granted(job, answer)
        self._dispatcher.pump()

    def _granted(self, job: Job, granted: GrantedClaim) -> None:
        self._claiming = False
        if job.state is JobState.RESERVED:
            self._held[job] = granted
            self._queue.launch(job)  # if its time ran out, `cancel` gives the claim back
        else:
            self._send(granted)  # withdrawn while the claim was in flight

    def _denied(self, job: Job, denial: DeniedClaim) -> None:
        self._claiming = False
        if job.state is JobState.RESERVED:
            if not self._signalled:
                self._block(denial.retry_in, locally=False)
            self._queue.unreserve(job)

    def _outage(self, job: Job, identity: ClaimIdentity, error: BaseException) -> None:
        self._claiming = False
        self._degrade(error)
        uncertain = GrantedClaim(identity=identity)
        if job.state is JobState.RESERVED and self._fits_locally():
            self._held[job] = uncertain
            self._uncertain.add(job)
            self._queue.launch(job)
            return
        self._park(uncertain)
        if job.state is JobState.RESERVED:
            self._block(_BACKOFF, locally=True)
            self._queue.unreserve(job)

    def _fits_locally(self) -> bool:
        """Whether one more job stays within this instance's share, without the backend."""
        live = max(1, self._scope.status().live_instances)
        if self._queue.in_flight >= self._share(live):
            return False
        if self._global_limit is None or self._running is None:
            return True
        return self._running() < max(1, self._global_limit // live)

    def _share(self, live_instances: int) -> int:
        return max(1, self._limit // max(1, live_instances))

    def _block(self, retry_in: float | None, *, locally: bool) -> None:
        self._open()
        self._blocked = True
        self._locally = locally
        if retry_in is not None:
            self._retry = self._dispatcher.timers.call_at(
                self._clock.now() + retry_in, self._try_again
            )

    def _open(self) -> None:
        self._blocked = False
        if self._retry is not None:
            self._retry.cancel()
            self._retry = None

    def _try_again(self) -> None:
        self._open()
        self._dispatcher.pump()

    # -- releasing ----------------------------------------------------------------

    def _give_back(self, request: Request) -> None:
        claim = self._held.pop(request, None)
        if claim is None:
            return
        if request in self._uncertain:
            self._uncertain.discard(request)
            if self._degraded_since is not None or self._scope.status().state != "healthy":
                self._park(claim)
                return
        self._send(claim)

    def _send(self, claim: GrantedClaim) -> None:
        self._spawn(self._release(claim), self._tasks, self._releasing)

    async def _release(self, claim: GrantedClaim) -> bool:
        await asyncio.sleep(0)
        try:
            await self._scope.release(claim)
        except Exception as error:  # never the caller's problem (D-199); sent again later
            self._degrade(error)
            self._park(claim)
            return False
        self._released = True
        self._delay = _BACKOFF
        return True

    def _park(self, claim: GrantedClaim) -> None:
        self._unreconciled.append(claim)
        del self._unreconciled[:-_KEPT]
        self._arm()

    def _arm(self) -> None:
        if self._resend is None and self._unreconciled and not self._closing:
            self._resend = self._dispatcher.timers.call_at(
                self._clock.now() + self._delay, self._resend_due
            )

    def _disarm(self) -> None:
        if self._resend is not None:
            self._resend.cancel()
            self._resend = None

    def _resend_due(self) -> None:
        self._resend = None
        self._delay = min(2 * self._delay, _LONGEST_RESEND)
        if self._scope.status().state == "healthy":
            self._reconcile()
        self._arm()

    def _reconcile(self) -> None:
        pending, self._unreconciled = self._unreconciled, []
        self._disarm()
        if pending:
            self._spawn(self._send_all(pending), self._tasks, self._releasing)

    async def _send_all(self, claims: list[GrantedClaim]) -> None:
        """Give `claims` back a few at a time; after a failure the rest wait."""
        for first in range(0, len(claims), _RESENT_AT_ONCE):
            batch = claims[first : first + _RESENT_AT_ONCE]
            if not all(await asyncio.gather(*map(self._release, batch))):
                for claim in claims[first + _RESENT_AT_ONCE :]:
                    self._park(claim)
                return
        # The backend took them all: an idle controller has no claim to learn it from.
        if not self._unreconciled and self._scope.status().state == "healthy":
            self._recover()

    # -- health and changes -------------------------------------------------------

    def _degrade(self, error: BaseException) -> None:
        if self._degraded_since is not None:
            return
        self._degraded_since = now = self._clock.now()
        if self._hub.has_listeners:
            reason = f"the scope call failed: {type(error).__name__}"
            live = self._scope.status().live_instances
            self._hub.emit(
                SynchronizationDegraded(self._source, now, self._scope.name, reason, live)
            )

    def _recover(self) -> None:
        since, self._degraded_since = self._degraded_since, None
        if since is not None:
            self._watch_reported = False  # a later failure is a new outage
        if since is not None and self._hub.has_listeners:
            now = self._clock.now()
            self._hub.emit(SynchronizationRecovered(self._source, now, now - since))
        if self._unreconciled and self._scope.status().state == "healthy":
            self._reconcile()

    async def _watch(self) -> None:
        """One wait for one change. The next claim arms the next one."""
        try:
            await self._scope.wait_changed()
        except Exception as error:
            # A closed provider is expected here; a claim tells the caller.
            if not (self._watch_reported or isinstance(error, ControllerClosedError)):
                self._watch_reported = True
                report_watch_failure(self._scope, error)
            await self._clock.sleep_until(self._clock.now() + _BACKOFF)
        else:
            self._watch_reported = False
        self._signalled = True
        if self._unreconciled and self._scope.status().state == "healthy":
            self._reconcile()
        if self._blocked:
            self._try_again()

    # -- tasks ------------------------------------------------------------------

    def _spawn(
        self, work: Coroutine[Any, Any, object], *owners: "set[asyncio.Task[object]]"
    ) -> None:
        task = asyncio.get_running_loop().create_task(work, context=context_without_job())
        for owned in owners:
            owned.add(task)
            task.add_done_callback(owned.discard)

    async def _drain(self) -> None:
        while self._tasks:
            await asyncio.wait(set(self._tasks))
