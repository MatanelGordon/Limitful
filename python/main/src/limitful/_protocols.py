"""Structural types that one utility uses to borrow another."""

from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar, TypeVarTuple

T = TypeVar("T")
Ts = TypeVarTuple("Ts")


class Controller(Protocol):
    """What a borrower needs from a controller: its name, and `run` without job options.

    `RateController` and `ThroughputController` satisfy it as they are. Closing is
    not part of it: a borrower never closes what it did not create.
    """

    @property
    def name(self) -> str:
        """The controller's name, as it appears in events and errors."""
        ...

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        """Run `fn(*args)` under the controller's budget and return its value."""
        ...
