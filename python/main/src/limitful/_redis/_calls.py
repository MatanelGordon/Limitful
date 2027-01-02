"""The cap on claim and release calls in flight: a burst must not look like an outage."""

import asyncio
from collections import deque


class CallSlots:
    """A fixed number of turns, handed out in order, and refused to all waiters at once."""

    def __init__(self, count: int) -> None:
        self._free = count
        self._waiting: deque[asyncio.Future[bool]] = deque()

    def try_take(self) -> bool:
        """Take a turn if one is free now."""
        if self._free == 0:
            return False
        self._free -= 1
        return True

    async def take(self) -> bool:
        """Wait for a turn; `False` if there is no point in sending any more."""
        if self.try_take():
            return True
        turn: asyncio.Future[bool] = asyncio.get_running_loop().create_future()
        self._waiting.append(turn)
        try:
            return await turn
        except asyncio.CancelledError:
            # The turn may have arrived together with the cancellation.
            if not turn.cancelled() and turn.result():
                self.give_back()
            raise

    def give_back(self) -> None:
        """Pass the turn to whoever waited longest."""
        while self._waiting:
            turn = self._waiting.popleft()
            if not turn.done():
                turn.set_result(True)
                return
        self._free += 1

    def refuse_waiting(self) -> None:
        """Redis was lost or the provider closed: nobody who waits may send."""
        while self._waiting:
            turn = self._waiting.popleft()
            if not turn.done():
                turn.set_result(False)
