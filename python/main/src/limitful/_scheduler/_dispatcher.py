"""The pump: the only place a job is selected and its capacity committed."""

import asyncio
import contextlib
import heapq
import itertools
from collections.abc import Generator, Sequence
from typing import Protocol

from .._time import Clock
from ._gates import Blocked, Gate, Request
from ._jobs import Job
from ._timers import NOISE, TimerHandle, Timers

# Stale heap entries tolerated before a heap is rebuilt, so churn cannot grow it.
_SLACK = 32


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

    Schedulers that share a gate must share a dispatcher. Among those whose head
    job their own gates grant, the oldest turn goes first.

    A start costs O(log K) for K busy schedulers: a pump looks only at members
    that changed and at the top of a heap of turns. A member refused by its own
    gates is parked until it changes, a slot of one of those gates is released,
    or the refusal's `until` passes. A gate changed from outside needs `pump()`.
    """

    def __init__(self, clock: Clock, *, gates: Sequence[Gate] = ()) -> None:
        self.clock = clock
        self.gates = tuple(gates)
        self.timers = Timers(clock)
        self._members: dict[Member, None] = {}
        # `_queued` are those with queued or waiting work; `_busy` also holds
        # those with work still running.
        self._queued: dict[Member, None] = {}
        self._waiting: set[Member] = set()
        self._busy: set[Member] = set()
        # Members to look at again, and those of them that may admit a waiter.
        self._dirty: dict[Member, None] = {}
        self._admit: dict[Member, None] = {}
        # Members that may start, by turn. An entry counts while `_turn` agrees.
        self._turns: list[tuple[int, Member]] = []
        self._turn: dict[Member, int] = {}
        # Parked members: by each of their own gates, and by wake-up time.
        self._parked: dict[int, dict[Member, None]] = {}
        self._sleeping: list[tuple[float, int, Member]] = []
        self._until: dict[Member, float] = {}
        self._ties = itertools.count()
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

    def track(self, member: Member, *, queued: bool, busy: bool, waiting: bool = False) -> None:
        """Record where `member` stands. It calls this after every job that moves."""
        if queued:
            self._queued[member] = None
        else:
            self._queued.pop(member, None)
        if waiting:
            self._waiting.add(member)
        else:
            self._waiting.discard(member)
        if busy:
            self._busy.add(member)
        else:
            self._busy.discard(member)
        self._dirty[member] = None

    def touch(self, member: Member) -> None:
        """Have the next pump look at `member` again, although none of its jobs moved."""
        self._dirty[member] = None

    def released(self, gates: Sequence[Gate]) -> None:
        """Capacity came back to `gates`: members they had refused may start now."""
        for gate in gates:
            if parked := self._parked.pop(id(gate), None):
                self._dirty.update(parked)

    def detach(self, member: Member) -> None:
        """Forget an idle member, as when a dynamic group is evicted."""
        if not member.idle:
            raise RuntimeError("a scheduler with live work cannot be detached")
        del self._members[member]
        self._dirty.pop(member, None)
        self._admit.pop(member, None)
        self._turn.pop(member, None)
        self._until.pop(member, None)
        for gate in member.gates:
            parked = self._parked.get(id(gate))
            if parked is not None:
                parked.pop(member, None)
                if not parked:
                    del self._parked[id(gate)]

    async def wait_idle(self) -> None:
        while not self.idle:
            waiter: asyncio.Future[None] = asyncio.get_running_loop().create_future()
            self._idle_waiters.append(waiter)
            await waiter

    def pump(self) -> None:
        """Start everything that may start, looking at every queue again.

        Call this after changing a gate from outside, such as a new limit.
        """
        self._dirty.update(self._queued)
        self.pump_changed()

    @contextlib.contextmanager
    def held(self) -> Generator[None, None, None]:
        """Start and admit nothing inside the block; call `pump` after it.

        For a change that announces job after job, as a shutdown does: a listener
        that pumps would move the jobs the change has not reached yet.
        """
        pumping, self._pumping = self._pumping, True
        try:
            yield
        finally:
            self._pumping = pumping

    def pump_changed(self) -> None:
        """Start everything that may start, given what members and gates reported.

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
            waiting, self._admit = self._admit, {}
            admitted = [
                (member, job)
                for member in waiting
                if member in self._members
                for job in member.admit_waiting()
            ]
            if admitted:
                queued += admitted
                self._requests += 1  # they may be able to start
                continue
            if self._dirty:
                self._requests += 1  # a waiting caller ran out of time
            elif handled == self._requests:
                self._arm_wake(wake_at)
                # Only those that did not start at once are reported as queued.
                announced, queued = queued, []
                for member, job in announced:
                    member.announce_queued(job)

    def _start_eligible(self) -> float | None:
        """Start jobs until none may; return when to try again, if a time is known."""
        self._wake_parked(self.clock.now())
        while True:
            now = self.clock.now()
            while self._dirty:
                batch, self._dirty = self._dirty, {}
                for member in batch:
                    self._review(member, now)
            if not self._turns:
                return self._next_wake()
            turn, member = self._turns[0]
            if self._turn.get(member) != turn:
                heapq.heappop(self._turns)
                continue
            job = member.candidate(now)
            if self._dirty:
                continue  # a timeout and its listeners changed things: choose again
            if job is None:
                self._until.pop(member, None)  # nothing left to wake it for
            if job is None or self._park_if_refused(member, job, now):
                self._turn.pop(member, None)
                heapq.heappop(self._turns)
                continue
            blocked = first_refusal(self.gates, job, now)
            if blocked is not None:
                # Never skip the queue whose turn it is for a cheaper job of another.
                return _earliest(self._next_wake(), blocked.until)
            gates = (*self.gates, *member.gates)
            for gate in gates:
                gate.commit(job, now)
            member.reserve(job, gates)

    def _review(self, member: Member, now: float) -> None:
        """Put a member that changed where it now belongs: in turn, parked or neither."""
        if member not in self._members:
            return  # evicted meanwhile
        if member in self._waiting:
            self._admit[member] = None
        job = member.candidate(now)
        if job is None:
            self._until.pop(member, None)  # nothing left to wake it for
        if job is None or self._park_if_refused(member, job, now):
            self._turn.pop(member, None)
            return
        self._until.pop(member, None)
        turn = member.next_turn()
        if self._turn.get(member) != turn:
            self._turn[member] = turn
            heapq.heappush(self._turns, (turn, member))
            if len(self._turns) > 2 * len(self._turn) + _SLACK:
                self._turns = [(at, each) for each, at in self._turn.items()]
                heapq.heapify(self._turns)

    def _park_if_refused(self, member: Member, job: Job, now: float) -> bool:
        blocked = first_refusal(member.gates, job, now)
        if blocked is None:
            return False
        for gate in member.gates:
            self._parked.setdefault(id(gate), {})[member] = None
        if blocked.until is None:
            self._until.pop(member, None)
        elif self._until.get(member) != blocked.until:
            self._until[member] = blocked.until
            heapq.heappush(self._sleeping, (blocked.until, next(self._ties), member))
            if len(self._sleeping) > 2 * len(self._until) + _SLACK:
                self._sleeping = [(at, next(self._ties), each) for each, at in self._until.items()]
                heapq.heapify(self._sleeping)
        return True

    def _wake_parked(self, now: float) -> None:
        # Once per pass: a gate that still refuses must not be asked in a loop.
        while (until := self._next_wake()) is not None and until <= now + NOISE:
            _, _, member = heapq.heappop(self._sleeping)
            del self._until[member]
            self._dirty[member] = None

    def _next_wake(self) -> float | None:
        while self._sleeping:
            until, _, member = self._sleeping[0]
            if self._until.get(member) == until:
                return until
            heapq.heappop(self._sleeping)
        return None

    def _arm_wake(self, wake_at: float | None) -> None:
        if self._wake is not None:
            if self._wake.active and self._wake.when == wake_at:
                return
            self._wake.cancel()
            self._wake = None
        if wake_at is not None:
            self._wake = self.timers.call_at(wake_at, self.pump_changed)


def _earliest(current: float | None, other: float | None) -> float | None:
    if current is None or other is None:
        return current if other is None else other
    return min(current, other)
