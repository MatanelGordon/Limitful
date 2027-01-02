"""The pump: the only place a job is selected and its capacity committed."""

import asyncio
from collections.abc import Sequence
from typing import Protocol

from .._time import Clock
from ._gates import Blocked, Gate, Request
from ._jobs import Job, JobState
from ._timers import TimerHandle, Timers


class Member(Protocol):
    """What the dispatcher needs from a scheduler."""

    @property
    def gates(self) -> tuple[Gate, ...]: ...

    @property
    def idle(self) -> bool: ...

    def candidate(self, now: float) -> Job | None: ...

    def next_turn(self) -> int: ...

    def reserve(self, job: Job, gates: tuple[Gate, ...]) -> None: ...

    def admit_waiting(self) -> list[Job]: ...

    def announce_queued(self, job: Job) -> None: ...


def first_refusal(gates: Sequence[Gate], request: Request, now: float) -> Blocked | None:
    """`None` when every gate grants; otherwise wait for the slowest that refuses."""
    until: float | None = None
    refused = False
    for gate in gates:
        blocked = gate.check(request, now)
        if blocked is None:
            continue
        if blocked.until is None:
            return blocked
        refused = True
        until = blocked.until if until is None else max(until, blocked.until)
    return Blocked(until) if refused else None


class Dispatcher:
    """Starts the jobs of one or more schedulers that share `gates`.

    Schedulers that share a gate must share a dispatcher: whenever capacity
    changes, every one of them is considered, oldest turn first.
    """

    def __init__(self, clock: Clock, *, gates: Sequence[Gate] = ()) -> None:
        self.clock = clock
        self.gates = tuple(gates)
        self.timers = Timers(clock)
        self._members: dict[Member, None] = {}
        # A pump visits only those with queued or waiting work, however many are
        # attached; `_busy` also holds those with work still running.
        self._queued: dict[Member, None] = {}
        self._busy: set[Member] = set()
        self._pumping = False
        self._requests = 0
        self._wake: TimerHandle | None = None
        self._idle_waiters: list[asyncio.Future[None]] = []

    @property
    def idle(self) -> bool:
        """No member has anything waiting, queued, reserved or running."""
        return not self._busy

    def attach(self, member: Member) -> None:
        self._members[member] = None

    def track(self, member: Member, *, queued: bool, busy: bool) -> None:
        """Record where `member` stands. It calls this after every job that moves."""
        if queued:
            self._queued[member] = None
        else:
            self._queued.pop(member, None)
        if busy:
            self._busy.add(member)
        else:
            self._busy.discard(member)

    def detach(self, member: Member) -> None:
        """Forget an idle member, as when a dynamic group is evicted."""
        if not member.idle:
            raise RuntimeError("a scheduler with live work cannot be detached")
        del self._members[member]

    async def wait_idle(self) -> None:
        while not self.idle:
            waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._idle_waiters.append(waiter)
            await waiter

    def pump(self) -> None:
        """Start everything that may start. Call after every state change.

        A call made while pumping (a launch, a listener) is folded into the
        running pump rather than nested.
        """
        self._requests += 1
        if self._pumping:
            return
        self._pumping = True
        try:
            self._serve()
        finally:
            self._pumping = False
        if self._idle_waiters and self.idle:
            waiters, self._idle_waiters = self._idle_waiters, []
            for waiter in waiters:
                if not waiter.done():
                    waiter.set_result(None)

    def _serve(self) -> None:
        """Start and admit until a whole pass raises no further request."""
        handled = 0
        queued: list[tuple[Member, Job]] = []
        while handled != self._requests:
            handled = self._requests
            wake_at = self._start_eligible()
            admitted = [
                (member, job) for member in list(self._queued) for job in member.admit_waiting()
            ]
            if admitted:
                queued += admitted
                self._requests += 1  # they may be able to start
            elif handled == self._requests:
                self._arm_wake(wake_at)
                # Only those that did not start at once are reported as queued.
                announced, queued = queued, []
                for member, job in announced:
                    member.announce_queued(job)

    def _start_eligible(self) -> float | None:
        """Start jobs until none may; return when to try again, if a time is known."""
        while True:
            now = self.clock.now()
            wake_at: float | None = None
            best: tuple[Member, Job] | None = None
            best_turn = 0
            for member in list(self._queued):
                job = member.candidate(now)
                if job is None:
                    continue
                blocked = first_refusal(member.gates, job, now)
                if blocked is not None:
                    wake_at = _earliest(wake_at, blocked.until)
                elif best is None or member.next_turn() < best_turn:
                    best, best_turn = (member, job), member.next_turn()
            if best is None:
                return wake_at
            member, job = best
            if job.state is not JobState.QUEUED:
                continue  # a timeout's listener withdrew it while later queues were read
            blocked = first_refusal(self.gates, job, now)
            if blocked is not None:
                # Never skip the queue whose turn it is for a cheaper job of another.
                return _earliest(wake_at, blocked.until)
            if job.state is not JobState.QUEUED:
                continue  # a listener ended it while the others were looked at
            gates = (*self.gates, *member.gates)
            for gate in gates:
                gate.commit(job, now)
            member.reserve(job, gates)

    def _arm_wake(self, wake_at: float | None) -> None:
        if self._wake is not None:
            if self._wake.active and self._wake.when == wake_at:
                return
            self._wake.cancel()
            self._wake = None
        if wake_at is not None:
            self._wake = self.timers.call_at(wake_at, self.pump)


def _earliest(current: float | None, other: float | None) -> float | None:
    if current is None or other is None:
        return current if other is None else other
    return min(current, other)
