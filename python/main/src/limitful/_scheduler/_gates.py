"""Capacity decisions: the gate protocol and the concurrency gate.

A gate answers one question, "may this job start now?". The dispatcher asks
every gate first and commits only when all of them grant, with no `await` in
between, so two jobs can never be granted the same unit of capacity.
"""

import math
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

# Float noise allowed between a computed start and the time it is compared with.
TIME_SLACK = 1e-9


def with_slack(when: float) -> float:
    """`when`, moved later by the noise a computed time may carry."""
    return when + max(TIME_SLACK, math.ulp(when))


@dataclass(frozen=True, slots=True)
class Blocked:
    """A gate's refusal.

    `until` is the earliest clock time worth asking again, later than now. `None`
    means only a change (a release, a raised limit) can help.
    """

    until: float | None = None


class Request(Protocol):
    """What a gate may look at: a queued job, or the options of an advisory query."""

    @property
    def cost(self) -> int:
        """Credits the job spends at launch."""
        ...

    @property
    def priority(self) -> int:
        """Higher is served first."""
        ...

    @property
    def start_by(self) -> float | None:
        """When a queued job gives up its place unstarted: the earlier of its
        queue-wait expiry and its deadline. `None` if it has neither."""
        ...


class Gate(Protocol):
    """One limit that every start must pass."""

    def check(self, request: Request, now: float) -> Blocked | None:
        """`None` to grant. Must not change anything."""
        ...

    def commit(self, request: Request, now: float) -> None:
        """Take the capacity that `check` has just granted."""
        ...

    def release(self, request: Request) -> None:
        """The job's work has really ended."""
        ...

    def cancel(self, request: Request) -> None:
        """The capacity was committed but the job never launched; give it all back."""
        ...

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        """`request` starts, behind `ahead`, no earlier than this, unless a job
        ahead is cancelled or the limits change.

        `None` when the gate cannot say. A value later than a deadline rejects
        the submission, so it must never be a guess: do not count a job ahead
        past its `start_by`, when it leaves by itself.
        """
        ...


class ConcurrencyGate:
    """At most `limit` committed jobs at once."""

    __slots__ = ("in_use", "limit")

    def __init__(self, limit: int) -> None:
        # Assign to change it, then pump the dispatcher. Lowering it never
        # interrupts running work: the gate just refuses until enough ends.
        self.limit = limit
        self.in_use = 0

    def check(self, request: Request, now: float) -> Blocked | None:
        return Blocked() if self.in_use >= self.limit else None

    def commit(self, request: Request, now: float) -> None:
        self.in_use += 1

    def release(self, request: Request) -> None:
        if self.in_use <= 0:
            raise RuntimeError("a concurrency slot was released twice")
        self.in_use -= 1

    def cancel(self, request: Request) -> None:
        self.release(request)

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        # A slot frees when user code ends, which nothing here can predict.
        return now if len(ahead) < self.limit - self.in_use else None
