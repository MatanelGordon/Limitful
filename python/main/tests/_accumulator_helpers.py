"""Shared doubles for the accumulator tests: a recording batch function and a factory.

Most `AA` tests run twice, against `AsyncAccumulator` and against
`WeightedAsyncAccumulator` with a constant weight of 1, which is WAA-008 and
WAA-016: the weighted class behaves the same wherever weight does not matter.
"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from types import TracebackType
from typing import Any, Literal

from limitful import AsyncAccumulator, WeightedAsyncAccumulator
from limitful.testing import ManualClock, settle

Kind = Literal["plain", "weighted"]
KINDS: tuple[Kind, ...] = ("plain", "weighted")


def upper(items: Sequence[str]) -> list[str | Exception]:
    return [item.upper() for item in items]


class Batch:
    """A recording batch function. With `gated`, each call waits until released."""

    def __init__(
        self,
        result: Callable[[Sequence[str]], Any] = upper,
        *,
        gated: bool = False,
    ) -> None:
        self.calls: list[list[str]] = []
        self.running = 0
        self.peak = 0
        self.cancelled = 0
        self.returned = 0
        self._result = result
        self._gated = gated
        self._gates: list[asyncio.Event] = []

    async def __call__(self, items: Sequence[str]) -> Any:
        self.calls.append(list(items))
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            if self._gated:
                gate = asyncio.Event()
                self._gates.append(gate)
                await gate.wait()
            self.returned += 1
            return self._result(items)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        finally:
            self.running -= 1

    async def release(self, calls: int = 1) -> None:
        """Let the oldest held calls return, then run until idle."""
        for _ in range(calls):
            self._gates.pop(0).set()
        await settle()

    async def open(self) -> None:
        """Let every held call return and hold no later one."""
        self._gated = False
        for gate in self._gates:
            gate.set()
        self._gates.clear()
        await settle()


async def _leave_at_once(acc: AsyncAccumulator[str, str], failed: bool) -> None:
    """Stop the work of a test that failed inside `async with`.

    The exit drains, and a drain waits forever for a gate that only the rest of the
    block would have opened: a regression would show as a hang instead of a failure.
    """
    if not failed:
        return
    for hook in (acc._settings.batch, acc._settings.compensate):  # pyright: ignore[reportPrivateUsage]
        gate = getattr(hook, "gate", None)
        if isinstance(gate, asyncio.Event):
            gate.set()
    await acc.aclose(mode="cancel-pending")


class Plain(AsyncAccumulator[str, str]):
    """An `AsyncAccumulator` that a failed test leaves at once."""

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await _leave_at_once(self, exc_type is not None)
        await super().__aexit__(exc_type, exc, tb)


class Weighted(WeightedAsyncAccumulator[str, str]):
    """A `WeightedAsyncAccumulator` that a failed test leaves at once."""

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await _leave_at_once(self, exc_type is not None)
        await super().__aexit__(exc_type, exc, tb)


def make(
    kind: Kind,
    batch: Callable[[Sequence[str]], Awaitable[Any]],
    *,
    clock: ManualClock,
    size: int = 3,
    interval: float = 1.0,
    **options: Any,
) -> AsyncAccumulator[str, str]:
    """An accumulator of either class whose batches hold at most `size` items."""
    if kind == "plain":
        return Plain(
            batch, max_batch_size=size, accumulation_interval=interval, clock=clock, **options
        )
    return Weighted(
        batch,
        weight=lambda _item: 1,
        max_batch_weight=size,
        over_max="reject",
        accumulation_interval=interval,
        clock=clock,
        **options,
    )


async def start(acc: AsyncAccumulator[str, str], *items: str) -> list["asyncio.Task[str]"]:
    """Submit each item from its own task, in order, and run until idle."""
    tasks = [asyncio.create_task(acc.submit(item)) for item in items]
    for task in tasks:
        # Not every test reads every outcome; an unread one is reported at random later.
        task.add_done_callback(lambda done: done.cancelled() or done.exception())
    await settle()
    return tasks


async def failure_of(task: "asyncio.Future[Any]") -> BaseException:
    """The exception a finished task raised."""
    await settle()
    assert task.done(), "the task is still pending"
    try:
        task.result()
    except BaseException as error:
        return error
    raise AssertionError("the task succeeded")
