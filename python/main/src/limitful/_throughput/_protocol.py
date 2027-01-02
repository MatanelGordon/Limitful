"""The gate protocol, as `limitful._scheduler` declares it.

The lead replaces these three with an import from `limitful._scheduler` when the
scheduler is merged; keep them structurally identical until then.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol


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
        """A time before which `request` certainly cannot start, behind `ahead`.

        `None` when the gate cannot say. A value later than a deadline rejects
        the submission, so it must never be a guess.
        """
        ...
