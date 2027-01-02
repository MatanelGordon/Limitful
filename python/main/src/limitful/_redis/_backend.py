"""One script call on Redis, bounded by `backend_timeout` on the injected clock."""

import asyncio
from collections.abc import Sequence

from .._time import Clock
from ._adapter import RedisAdapter, RedisValue
from ._scripts import Script


# Loop turns a reply gets after the timer: a blocked loop fires the timer while
# the reply is already in the socket.
_GRACE_TURNS = 20


class BackendTimeoutError(Exception):
    """Redis did not answer in time, so it counts as down (D-208)."""


def reason_for(error: Exception) -> str:
    """The short text a `SynchronizationDegraded` event carries."""
    if isinstance(error, BackendTimeoutError):
        return "backend-timeout"
    # Never the client's message, which can name hosts.
    return f"backend-error: {type(error).__name__}: the Redis call failed"


def is_request_error(error: Exception) -> bool:
    """Whether a failure belongs to the call's own key or names, not to Redis being away."""
    return isinstance(error, UnicodeError) or "WRONGTYPE" in str(error)


def _retrieve(task: "asyncio.Task[object]") -> None:
    if not task.cancelled():
        task.exception()


class Backend:
    """Runs scripts through an adapter and gives up on a slow one."""

    def __init__(self, adapter: RedisAdapter, *, timeout: float, clock: Clock) -> None:
        self._adapter = adapter
        self.timeout = timeout
        self._clock = clock
        # Calls that were given up on, held until they have unwound.
        self._abandoned: set[asyncio.Task[object]] = set()

    async def run(self, script: Script, keys: Sequence[str], args: Sequence[RedisValue]) -> object:
        """The script's reply; `BackendTimeoutError` or the adapter's error otherwise.

        Whether a call that failed this way reached Redis is unknown.
        """
        loop = asyncio.get_running_loop()
        call = loop.create_task(self._invoke(script, keys, args))
        # Whoever stops waiting, a failure of the call is never "never retrieved".
        call.add_done_callback(_retrieve)
        timer = loop.create_task(self._clock.sleep_until(self._clock.now() + self.timeout))
        try:
            await asyncio.wait((call, timer), return_when=asyncio.FIRST_COMPLETED)
            for _ in range(_GRACE_TURNS):
                if call.done():
                    break
                await asyncio.sleep(0)
        finally:
            timer.cancel()
            if not call.done():
                self._abandon(call)
        # A reply that arrived together with the timer still counts.
        if not call.done():
            raise BackendTimeoutError
        if call.cancelled():
            # The adapter's own cancellation must not look like the caller's.
            raise ConnectionError("the Redis call was cancelled inside the adapter")
        return call.result()

    async def _invoke(
        self, script: Script, keys: Sequence[str], args: Sequence[RedisValue]
    ) -> object:
        return await self._adapter.evalsha_or_eval(script.source, script.sha1, keys, args)

    def _abandon(self, call: "asyncio.Task[object]") -> None:
        # Not awaited: an adapter that ignores cancellation must not hold us.
        call.cancel()
        self._abandoned.add(call)
        call.add_done_callback(self._abandoned.discard)
