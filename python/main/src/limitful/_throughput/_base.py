"""What every time limit shares: the time rule, the gate methods and the undo list.

A limit is described by two operations in integer nanoseconds, `ready_at` and
`spend`. `TimeGate` builds the gate protocol from them, and runs the same two on
a copy to project the queue ahead, so an estimate cannot disagree with `check`.
"""

import math
import operator
from abc import ABC, abstractmethod
from collections.abc import Callable, Sequence
from fractions import Fraction
from typing import Generic, NamedTuple, Protocol, TypeVar

from .._scheduler import TIME_SLACK, Blocked, Request

NS = 1_000_000_000
TOLERANCE_NS = round(TIME_SLACK * NS)  # the engine's, in the units used here
# Far beyond the time tolerance on any clock: a period near it would limit nothing.
MIN_PERIOD = 1e-6
T = TypeVar("T")


class At(NamedTuple):
    """One instant, twice: `stamp` to record, `reached` to decide boundaries."""

    stamp: int
    reached: int

    @classmethod
    def of(cls, stamp: int) -> "At":
        """The instant `stamp`, with its tolerance: 1 ns, or one float step of the clock."""
        return cls(stamp, stamp + max(TOLERANCE_NS, math.ceil(math.ulp(stamp / NS) * NS)))


def stamp(now: float) -> int:
    """`now` to the nearest nanosecond."""
    # In two parts: `now * NS` alone would be off by hundreds of ns on a large clock.
    whole = math.floor(now)
    return whole * NS + round((now - whole) * NS)


def reached(now: float) -> int:
    """The latest boundary that has arrived at `now`, the tolerance included."""
    return At.of(stamp(now)).reached


def seconds(ns: int) -> float:
    """Nanoseconds as clock seconds."""
    return ns / NS


def nanoseconds(value: float, name: str) -> int:
    """A validated duration in nanoseconds, exact even for huge values."""
    ns = round(Fraction(value) * NS)
    if ns < 1:
        raise ValueError(f"{name} must be at least one nanosecond, got {value!r}")
    return ns


def period_ns(value: float, name: str) -> int:
    """A validated period in nanoseconds, refused if it is within the time tolerance."""
    if value < MIN_PERIOD:
        raise ValueError(f"{name} must be at least {MIN_PERIOD:g} s, got {value!r}")
    return nanoseconds(value, name)


def ceil_div(value: int, divisor: int) -> int:
    """`value / divisor`, rounded up."""
    return -(-value // divisor)


class Ticket(Protocol):
    """How to take one spend back."""

    def undo(self) -> None:
        """The job never launched."""
        ...

    def seal(self) -> None:
        """The job launched, so the spend is final."""
        ...


class Plan(Protocol):
    """The two operations of a limit, on state that may be a throwaway copy."""

    def ready_at(self, cost: int, now: int) -> int | None:
        """The first nanosecond, `now` or later, at which `cost` fits; `None` if unknown."""
        ...

    def spend(self, cost: int, at: At) -> Ticket:
        """Take `cost`, which `ready_at` has just allowed."""
        ...


class _Entry(Generic[T]):
    __slots__ = ("_journal", "_revert", "cancelled", "previous", "value")

    def __init__(self, journal: "Journal[T]", value: T, revert: Callable[[T], None]) -> None:
        self._journal = journal
        self._revert = revert
        self.value = value
        self.previous = journal.top
        self.cancelled = False

    def undo(self) -> None:
        self.cancelled = True
        journal = self._journal
        if journal.top is not self:
            return  # a later spend was computed on top of this one
        while journal.top is not None and journal.top.cancelled:
            journal.top._revert(journal.top.value)
            journal.top = journal.top.previous

    def seal(self) -> None:
        self.previous = None


class Journal(Generic[T]):
    """Spends that can only be reverted newest first.

    For state where giving back an older spend, after a newer one was computed
    from it, could allow more than never spending it. It stays unreverted until
    every newer one is cancelled too, which only makes jobs start later.
    """

    def __init__(self) -> None:
        self.top: _Entry[T] | None = None

    def push(self, value: T, revert: Callable[[T], None]) -> Ticket:
        """Remember one spend."""
        self.top = _Entry(self, value, revert)
        return self.top


def settle(plan: Plan, cost: int, at: At) -> At | None:
    """Ask `plan` again at each time it names; return the instant `cost` fits."""
    while (ready := plan.ready_at(cost, at.reached)) is not None:
        if ready <= at.reached:
            return at
        # Through a float and back, as the timer that wakes the pump will go.
        at = At.of(stamp(seconds(ready)))
    return None


class _Walk:
    """The queue ahead as already walked, kept for the next query to extend.

    Without it every submission with a deadline walks the whole queue again.
    Every decision after the first start is taken at a projected time, so the
    walk does not depend on when it was asked until that start arrives.
    """

    __slots__ = ("ahead", "first", "plan", "since", "start", "stuck")

    def __init__(self, plan: Plan, present: At) -> None:
        self.plan = plan
        self.since = present.stamp
        self.start = present
        self.first: int | None = None  # when the head of the queue moves
        self.ahead: list[Request] = []
        self.stuck = False  # a job ahead can never start, whatever the time

    def serves(self, present: At, ahead: Sequence[Request]) -> bool:
        """Whether a fresh walk at `present` would begin with exactly this one."""
        walked = self.ahead
        if len(ahead) < len(walked) or not all(map(operator.is_, walked, ahead)):
            return False
        if present.stamp <= self.since:
            return present.stamp == self.since
        if self.first is None:
            return self.stuck  # the head itself can never start
        return present.reached < self.first

    def add(self, job: Request) -> None:
        """Walk one more job."""
        self.ahead.append(job)
        if self.stuck:
            return
        settled = settle(self.plan, job.cost, self.start)
        if job.start_by is not None:
            leaves = At.of(stamp(job.start_by))
            if settled is None or settled.reached >= leaves.stamp:
                # It holds the head of the queue until then, and spends nothing.
                self._move(max(self.start, leaves))
                return
        if settled is None:
            self.stuck = True
            return
        self._move(settled)
        self.plan.spend(job.cost, settled)

    def _move(self, start: At) -> None:
        self.start = start
        if self.first is None:
            self.first = start.stamp


class TimeGate(ABC):
    """The gate protocol over `ready_at` and `spend`."""

    def __init__(self) -> None:
        # By identity: a request need not be hashable. Holding it keeps the id ours.
        self._held: dict[int, tuple[Request, Ticket]] = {}
        self._walk: _Walk | None = None

    def _changed(self) -> None:
        """Call after anything that changes what `ready_at` or `spend` would do."""
        self._walk = None

    @property
    @abstractmethod
    def max_cost(self) -> int | None:
        """The largest cost that can ever start, or `None` for no ceiling."""

    @abstractmethod
    def ready_at(self, cost: int, now: int) -> int | None:
        """See `Plan.ready_at`."""

    @abstractmethod
    def spend(self, cost: int, at: At) -> Ticket:
        """See `Plan.spend`."""

    @abstractmethod
    def plan(self) -> Plan:
        """A copy to spend from without touching this gate."""

    def check(self, request: Request, now: float) -> Blocked | None:
        """`None` to grant. Changes nothing."""
        present = reached(now)
        ready = self.ready_at(request.cost, present)
        if ready is None:
            return Blocked()
        if ready <= present:
            return None
        # Later than now: `ready` is past the tolerance, which spans a float step.
        return Blocked(seconds(ready))

    def commit(self, request: Request, now: float) -> None:
        """Spend the cost that `check` has just granted."""
        ticket = self.spend(request.cost, At.of(stamp(now)))
        self._held[id(request)] = (request, ticket)
        self._changed()

    def release(self, request: Request) -> None:
        """The work ended; a time credit does not come back."""
        held = self._held.pop(id(request), None)
        if held is not None:
            held[1].seal()
            self._changed()

    def cancel(self, request: Request) -> None:
        """The job never launched; give back what has not been replaced since."""
        held = self._held.pop(id(request), None)
        if held is not None:
            held[1].undo()
            self._changed()

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        """When `request` could start if `ahead` all start first, as soon as allowed."""
        present = At.of(stamp(now))
        walk = self._walk
        if walk is None or not walk.serves(present, ahead):
            walk = _Walk(self.plan(), present)
        for job in ahead[len(walk.ahead) :]:
            walk.add(job)
        self._walk = walk if walk.ahead else None
        if walk.stuck:
            return None
        settled = settle(walk.plan, request.cost, walk.start if walk.ahead else present)
        if settled is None:
            return None
        return now if settled == present else seconds(settled.stamp)
