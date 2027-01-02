"""A read function whose outcomes and timing a probe test controls."""

import asyncio


class Reader:
    """Returns the number of the call, unless told to hold or to fail.

    `active` and `peak` are counted inside the read itself, so an overlap cannot
    go unseen.
    """

    def __init__(self) -> None:
        self.calls = 0
        self.active = 0
        self.peak = 0
        self.cancelled = 0
        self.failure: BaseException | None = None
        self._gate = asyncio.Event()
        self._gate.set()

    def hold(self) -> None:
        """Keep every later read waiting until `release`."""
        self._gate.clear()

    def release(self) -> None:
        """Let every held read finish."""
        self._gate.set()

    async def __call__(self) -> int:
        self.calls += 1
        number = self.calls
        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await self._gate.wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.active -= 1
        if self.failure is not None:
            raise self.failure
        return number


class Stubborn:
    """A read that does not end at the first cancellation.

    After being cancelled it waits for `finish`, then raises `error` or returns
    `value`, or lets the cancellation through when neither is set.
    """

    def __init__(self, *, value: int | None = None, error: Exception | None = None) -> None:
        self.value = value
        self.error = error
        self.calls = 0
        self.cancelled = 0
        self.ended = 0
        self.finish = asyncio.Event()
        self._never = asyncio.Event()

    async def __call__(self) -> int:
        self.calls += 1
        try:
            await self._never.wait()
        except asyncio.CancelledError:
            self.cancelled += 1
            await self.finish.wait()
            if self.error is not None:
                raise self.error from None
            if self.value is not None:
                return self.value
            raise
        finally:
            self.ended += 1
        raise AssertionError("never released")


def other_tasks() -> set["asyncio.Task[object]"]:
    """Every unfinished task except the test's own."""
    current = asyncio.current_task()
    return {task for task in asyncio.all_tasks() if task is not current}
