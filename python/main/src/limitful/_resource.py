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
- `_escalate_close()` runs once, synchronously, when a drain becomes
  cancel-pending. It must do what cancel-pending does.
- `self._escalate()` makes that change from inside, for a controller whose
  `graceful_shutdown_period` ends during a drain.
- Order: the state changes and `StateChanged` is emitted, then the hook runs,
  so `StateChanged` precedes the `JobFinished` and `JobRejected` events the
  hook causes.
- The hooks (`_on_enter` too) and the closing task see no `current_job()`, even
  when a job entered the resource or asked for the shutdown, so tasks and timers
  they create belong to no job.
- A `StateChanged` listener may start `aclose`, also with an eager task factory:
  a request made while the state is changing waits until the hook has run.
- `_wait_closed()` returns when every piece of work the resource owns has
  ended. It runs in a task the resource owns, so a caller who stops waiting
  does not stop the shutdown. It must also notice an escalation made while it
  is waiting. The resource is `closed` when it returns or raises.
- `_wait_closed()` must absorb the `CancelledError` of the jobs it cancels (for
  example with `asyncio.wait`). One that escapes becomes a `RuntimeError` for
  the callers of `aclose`. If the closing task itself is cancelled, as when the
  loop is torn down, the resource stays in its closing state and a later
  `aclose` runs `_wait_closed()` again.
- `_on_enter()` is optional: start background work on `async with`. It runs
  once, however often the resource is entered. `aclose` can run while it is
  suspended, so check `self._state` after each `await` before starting
  anything, or the new work outlives the shutdown.
- A second or nested `async with` returns the resource without starting it
  again. Leaving any of the blocks closes it.
- `aclose()` called from inside the resource's own job, as a drain with no
  grace period, would wait for itself. The base does not detect this: it is a
  caller error (a controller may detect it).
"""

import asyncio
import itertools
from abc import ABC, abstractmethod
from types import TracebackType
from typing import Literal, Self

from ._errors import ControllerClosedError, describe
from ._events import EventHub, Listener, ResourceState, StateChanged, Subscription
from ._options import clear_current_job, context_without_job, reset_current_job
from ._time import Clock, resolve_clock

CloseMode = Literal["drain", "cancel-pending"]

_TRANSITIONS: dict[ResourceState, tuple[ResourceState, ...]] = {
    "running": ("draining", "cancelling"),
    "draining": ("cancelling", "closed"),
    "cancelling": ("closed",),
    "closed": (),
}

# Only makes generated names readable. Nothing is looked up by it, and names
# are not unique across processes.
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
        # Whether the end of the closing task has reached a caller or the loop.
        self._close_seen = False
        self._entry: asyncio.Event | None = None
        # While listeners hear of a change, what they ask for must not overtake its hook.
        self._announcing = False
        self._escalation_held = False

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
            raise ValueError(f"mode must be 'drain' or 'cancel-pending', got {describe(mode)}")
        self._bind_loop()
        if self._announcing:
            # Only an eager task started by a `StateChanged` listener gets here.
            if mode == "cancel-pending":
                self._escalate()
            await asyncio.sleep(0)  # let the change and its hook finish
        if self._state == "running":
            self._start_close(mode)
        elif mode == "cancel-pending":
            self._escalate()
        closer = self._ensure_closer()
        if closer is None:
            return
        self._close_waiters += 1
        try:
            # Not `asyncio.shield`: since Python 3.14 it reports the closer's failure to the
            # loop itself once this caller has been cancelled, on top of our own report.
            await asyncio.wait((closer,))
            self._close_seen = True
            closer.result()
        finally:
            self._close_waiters -= 1
            self._report_unseen_failure(closer)

    async def __aenter__(self) -> Self:
        self._bind_loop()
        self._require_running()
        if self._entry is not None:
            await self._entry.wait()
            self._require_running()
            return self
        self._entry = asyncio.Event()
        # Start-up work belongs to the resource, not to a job that enters it.
        token = clear_current_job()
        try:
            await self._on_enter()
            self._require_running()
        except BaseException:
            await self._abandon_entry()
            raise
        finally:
            reset_current_job(token)
            self._entry.set()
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
                f"{describe(self._name)} is bound to another event loop. A Limitful resource works on "
                "one loop only: create it inside that loop (main(), a lifespan, or a test)."
            )

    def _require_running(self) -> None:
        if self._state != "running":
            raise ControllerClosedError(source=self._name)

    async def _abandon_entry(self) -> None:
        # `__aexit__` will not run, so nothing else would stop what started.
        try:
            if self._state == "running":
                self._start_close("cancel-pending")
        except Exception as error:
            self._report(error)
        # No `result()`: the entry error is the one to raise, and a failed close
        # that no `aclose` caller receives is reported by the done callback.
        closer = self._ensure_closer()
        if closer is not None:
            await asyncio.wait((closer,))

    def _transition(self, current: ResourceState) -> None:
        previous = self._state
        if current not in _TRANSITIONS[previous]:
            raise RuntimeError(f"{describe(self._name)} cannot go from {previous} to {current}")
        self._state = current
        if self._hub.has_listeners:
            self._hub.emit(StateChanged(self._name, self._clock.now(), previous, current))

    def _announce(self, current: ResourceState) -> None:
        self._announcing = True
        try:
            self._transition(current)
        finally:
            self._announcing = False

    def _start_close(self, mode: CloseMode) -> None:
        self._announce("draining" if mode == "drain" else "cancelling")
        try:
            try:
                context_without_job().run(self._begin_close, mode)
            finally:
                if self._escalation_held:
                    self._escalation_held = False
                    self._escalate()
        finally:
            self._ensure_closer()

    def _escalate(self) -> None:
        """Turn a drain into cancel-pending; in any other state, do nothing."""
        if self._state != "draining":
            return
        if self._announcing:
            self._escalation_held = True
            return
        self._announce("cancelling")
        context_without_job().run(self._escalate_close)

    def _ensure_closer(self) -> "asyncio.Task[None] | None":
        """The closing task, or `None` when the resource is closed and there is none to await."""
        closer = self._closer
        # A cancelled closer (a loop being torn down) would otherwise make a later
        # `aclose` raise CancelledError in a caller nobody cancelled.
        if closer is None or closer.cancelled():
            # An eager closing task reaches `closed` before it is stored here.
            if self._state == "closed":
                return None
            closer = asyncio.get_running_loop().create_task(
                self._run_close(), context=context_without_job()
            )
            closer.add_done_callback(self._report_unseen_failure)
            self._closer = closer
            self._close_seen = False
        return closer

    async def _run_close(self) -> None:
        try:
            await self._wait_closed()
        except asyncio.CancelledError as error:
            task = asyncio.current_task()
            if task is not None and task.cancelling():
                raise
            # It came from owned work. Left alone it would reach `aclose` callers
            # as a cancellation nobody asked for, and the state would never end.
            self._transition("closed")
            raise RuntimeError(
                f"closing {describe(self._name)} failed: _wait_closed let a CancelledError "
                "of its own work escape"
            ) from error
        except Exception:
            self._transition("closed")
            raise
        self._transition("closed")

    def _report_unseen_failure(self, closer: "asyncio.Task[None]") -> None:
        """Report a failed close that no caller is left to receive."""
        if self._close_waiters or self._close_seen or not closer.done() or closer.cancelled():
            return
        error = closer.exception()
        if error is not None:
            self._close_seen = True
            self._report(error)

    def _report(self, error: BaseException) -> None:
        asyncio.get_running_loop().call_exception_handler(
            {"message": f"closing {describe(self._name)} failed", "exception": error}
        )

    async def _on_enter(self) -> None:
        """Start background work when the resource is entered."""
        return None  # optional, so not abstract

    @abstractmethod
    def _begin_close(self, mode: CloseMode) -> None:
        """Start shutting down in `mode`. The state has already changed and been announced."""

    @abstractmethod
    def _escalate_close(self) -> None:
        """Apply cancel-pending to a drain. The state has already changed and been announced."""

    @abstractmethod
    async def _wait_closed(self) -> None:
        """Return when all owned work has ended, absorbing its cancellations."""
