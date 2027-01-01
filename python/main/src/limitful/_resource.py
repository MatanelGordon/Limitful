"""The shared base of every stateful utility: name, loop, events, and lifecycle.

How to use this from a utility
------------------------------
Subclass `Resource`, pass `kind` (the prefix of a generated name), `name` and
`clock`, and use `self.name`, `self._clock`, `self._hub` and `self._state`.

    running -> draining -> cancelling -> closed     (D-241)
    running -> cancelling -> closed
    draining -> closed

- Every public operation that touches the loop calls `self._bind_loop()` first.
- A submission checks `self._state != "running"` and refuses the work with
  `ControllerClosedError` (announcing the rejection itself if it must).
- `_begin_close(mode)` runs once, synchronously, on the first `aclose`. Stop
  accepting work, cancel what this mode cancels, and start any grace timer.
- `_escalate_close()` runs once, synchronously, when cancel-pending arrives
  during a drain. It must do what cancel-pending does.
- `_wait_closed()` returns when every piece of work the resource owns has
  ended. It runs in a task the resource owns, so a caller who stops waiting
  does not stop the shutdown. It must also notice an escalation made while it
  is waiting. The resource is `closed` when it returns or raises.
- `_on_enter()` is optional: start background work on `async with`. `aclose`
  can run while it is suspended, so check `self._state` after each `await`
  before starting anything, or the new work outlives the shutdown.
"""

import asyncio
import itertools
from abc import ABC, abstractmethod
from types import TracebackType
from typing import Literal, Self

from ._errors import ControllerClosedError
from ._events import EventHub, Listener, ResourceState, StateChanged, Subscription
from ._time import Clock, resolve_clock

CloseMode = Literal["drain", "cancel-pending"]

_TRANSITIONS: dict[ResourceState, tuple[ResourceState, ...]] = {
    "running": ("draining", "cancelling"),
    "draining": ("cancelling", "closed"),
    "cancelling": ("closed",),
    "closed": (),
}

# Only for readable generated names; nothing is looked up by them.
_numbers: dict[str, "itertools.count[int]"] = {}


def _resolve_name(kind: str, name: object) -> str:
    if name is None:
        return f"{kind}-{next(_numbers.setdefault(kind, itertools.count(1)))}"
    if not isinstance(name, str):
        raise TypeError(f"name must be a string, got {type(name).__name__}")
    if not name:
        raise ValueError("name must not be empty")
    return name


class Resource(ABC):
    """Something that owns a lifetime: subscribe to it, close it, or `async with` it."""

    def __init__(self, *, kind: str, name: str | None = None, clock: Clock | None = None) -> None:
        self._name = _resolve_name(kind, name)
        self._clock = resolve_clock(clock)
        self._hub = EventHub()
        self._state: ResourceState = "running"
        self._loop: asyncio.AbstractEventLoop | None = None
        self._closer: asyncio.Task[None] | None = None
        self._close_waiters = 0

    @property
    def name(self) -> str:
        """The name in events and errors: the one given, or a generated one."""
        return self._name

    def subscribe(self, listener: Listener) -> Subscription:
        """Call `listener` with every event from now on."""
        return self._hub.subscribe(listener)

    async def aclose(self, *, mode: CloseMode = "drain") -> None:
        """Shut down and return once all work has ended.

        `drain` runs what is queued; `cancel-pending` cancels it. Calling again
        awaits the same shutdown. `cancel-pending` escalates a drain, never the
        reverse. Cancelling this call stops the waiting, not the shutdown.
        """
        if mode not in ("drain", "cancel-pending"):
            raise ValueError(f"mode must be 'drain' or 'cancel-pending', got {mode!r}")
        self._bind_loop()
        if self._state == "running":
            self._start_close(mode)
        elif self._state == "draining" and mode == "cancel-pending":
            self._transition("cancelling")
            self._escalate_close()
        closer = self._ensure_closer()
        self._close_waiters += 1
        try:
            # Not `asyncio.shield`: since Python 3.14 it reports the closer's failure to the
            # loop itself once this caller has been cancelled, on top of our own report.
            await asyncio.wait((closer,))
            closer.result()
        finally:
            self._close_waiters -= 1

    async def __aenter__(self) -> Self:
        self._bind_loop()
        if self._state != "running":
            raise ControllerClosedError(source=self._name)
        try:
            await self._on_enter()
        except BaseException:
            # `__aexit__` will not run, so nothing else would stop what started.
            if self._state == "running":
                self._start_close("cancel-pending")
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()

    def _bind_loop(self) -> None:
        """Tie the resource to the running loop on first use, and check it after."""
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError(
                f"{self._name!r} is bound to another event loop. A Limitful resource works on "
                "one loop only: create it inside that loop (main(), a lifespan, or a test)."
            )

    def _transition(self, current: ResourceState) -> None:
        previous = self._state
        if current not in _TRANSITIONS[previous]:
            raise RuntimeError(f"{self._name!r} cannot go from {previous} to {current}")
        self._state = current
        if self._hub.has_listeners:
            self._hub.emit(StateChanged(self._name, self._clock.now(), previous, current))

    def _start_close(self, mode: CloseMode) -> None:
        self._transition("draining" if mode == "drain" else "cancelling")
        try:
            self._begin_close(mode)
        finally:
            self._ensure_closer()

    def _ensure_closer(self) -> "asyncio.Task[None]":
        closer = self._closer
        # A cancelled closer (a loop being torn down) would otherwise make a later
        # `aclose` raise CancelledError in a caller nobody cancelled.
        if closer is None or closer.cancelled():
            closer = asyncio.get_running_loop().create_task(self._run_close())
            closer.add_done_callback(self._report_unawaited_failure)
            self._closer = closer
        return closer

    async def _run_close(self) -> None:
        try:
            await self._wait_closed()
        except Exception:
            self._transition("closed")
            raise
        self._transition("closed")

    def _report_unawaited_failure(self, closer: "asyncio.Task[None]") -> None:
        if closer.cancelled():
            return
        error = closer.exception()
        if error is not None and not self._close_waiters:
            closer.get_loop().call_exception_handler(
                {"message": f"closing {self._name!r} failed", "exception": error}
            )

    async def _on_enter(self) -> None:
        """Start background work when the resource is entered."""
        return None  # optional, so not abstract

    @abstractmethod
    def _begin_close(self, mode: CloseMode) -> None:
        """Start shutting down in `mode`."""

    @abstractmethod
    def _escalate_close(self) -> None:
        """Turn the drain in progress into cancel-pending."""

    @abstractmethod
    async def _wait_closed(self) -> None:
        """Return when all owned work has ended."""
