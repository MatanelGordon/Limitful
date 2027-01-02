"""A clock and a driver that move a scenario one event-loop turn at a time.

`ManualClock.advance` runs the loop until it is idle, which skips over the turns
in which a timer has fired and the woken code has not finished. `StepClock` only
resolves the futures, so a cancellation can be placed in every one of those turns.
"""

import asyncio
import heapq
import itertools
from collections.abc import Callable, Coroutine, Mapping, Sequence
from typing import Any

MAX_TURNS = 4_000


class StepClock:
    """A `Clock` that moves only to the next deadline, and never settles the loop."""

    def __init__(self) -> None:
        self._now = 0.0
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []
        self._order = itertools.count()

    def now(self) -> float:
        return self._now

    async def sleep_until(self, deadline: float, /) -> None:
        if deadline <= self._now:
            await asyncio.sleep(0)
            return
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        entry = (deadline, next(self._order), future)
        heapq.heappush(self._sleepers, entry)
        try:
            await future
        finally:
            if entry in self._sleepers:
                self._sleepers.remove(entry)
                heapq.heapify(self._sleepers)

    @property
    def pending(self) -> int:
        return sum(not future.done() for _, _, future in self._sleepers)

    def fire_next(self) -> bool:
        """Move to the earliest live deadline and wake its sleepers."""
        live = [entry for entry in self._sleepers if not entry[2].done()]
        if not live:
            return False
        deadline = min(live)[0]
        self._now = max(self._now, deadline)
        for at, _, future in live:
            if at <= deadline:
                future.set_result(None)
        return True


def loop_is_idle() -> bool:
    ready: Any = getattr(asyncio.get_running_loop(), "_ready")  # noqa: B009
    return not ready


async def drive(
    tasks: Sequence["asyncio.Task[Any]"],
    clock: StepClock,
    actions: Mapping[int, Callable[[], object]] | None = None,
) -> int:
    """Turn the loop until every task is done; return how many turns that took.

    `actions[n]` runs before turn `n`. When nothing is ready, the clock moves to
    its next deadline. An assertion says which task hangs.
    """
    turn = 0
    while not all(task.done() for task in tasks):
        if actions is not None and turn in actions:
            actions[turn]()
        await asyncio.sleep(0)
        turn += 1
        assert turn < MAX_TURNS, f"still busy after {turn} turns"
        if loop_is_idle() and not all(task.done() for task in tasks):
            later = actions is not None and any(at >= turn for at in actions)
            if not clock.fire_next() and not later:
                hung = [task.get_name() for task in tasks if not task.done()]
                raise AssertionError(f"nothing can run and these never settle: {hung}")
    # A caller may be answered before its job has unwound (D-248): let that happen.
    for _ in range(100):
        if loop_is_idle():
            break
        await asyncio.sleep(0)
    return turn


async def finish(closing: "asyncio.Task[Any]", clock: StepClock, *, allowed: int = 0) -> None:
    """Drive a close to its end, then check that no task or timer is left behind."""
    await drive([closing], clock)
    closing.result()
    for _ in range(20):
        await asyncio.sleep(0)
    left = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
    assert len(left) <= allowed, f"tasks left after close: {left}"
    assert clock.pending == 0, f"{clock.pending} timers left after close"


def outcome_of(task: "asyncio.Task[Any]") -> object:
    """The value, the exception, or the string "cancelled"."""
    if task.cancelled():
        return "cancelled"
    error = task.exception()
    return error if error is not None else task.result()


class Gauge:
    """The running count of jobs, its peak, and what started."""

    def __init__(self) -> None:
        self.running = 0
        self.peak = 0
        self.started: list[object] = []

    async def job(self, name: object, turns: int = 2, cleanup: int = 1) -> object:
        self.running += 1
        self.peak = max(self.peak, self.running)
        self.started.append(name)
        try:
            for _ in range(turns):
                await asyncio.sleep(0)
            return name
        finally:
            # A job that is slow to stop keeps its slot until it has really ended.
            try:
                for _ in range(cleanup):
                    await asyncio.sleep(0)
            finally:
                self.running -= 1


def spawn(work: Coroutine[Any, Any, Any], name: str) -> "asyncio.Task[Any]":
    # The coroutine itself is the task: one cancelled before its first step is closed cleanly.
    return asyncio.create_task(work, name=name)


def by_name(name: object, turns: int = 2, cleanup: int = 1) -> str:
    """The sharing key of `Gauge.job`, whose signature it has to have."""
    return str(name)


def cancel_plan(
    tasks: Sequence["asyncio.Task[Any]"], plan: dict[int, int], cancelled: set[int]
) -> dict[int, Callable[[], None]]:
    """`plan` maps a task's index to the turn it is cancelled in."""
    actions: dict[int, list[int]] = {}
    for victim, turn in plan.items():
        actions.setdefault(turn, []).append(victim)

    def make(victims: list[int]) -> Callable[[], None]:
        def act() -> None:
            for victim in victims:
                if tasks[victim].cancel():
                    cancelled.add(victim)

        return act

    return {turn: make(victims) for turn, victims in actions.items()}


def require_cancelled(tasks: list["asyncio.Task[Any]"], cancelled: set[int]) -> None:
    for index, task in enumerate(tasks):
        if index in cancelled:
            assert task.cancelled(), f"caller {index} swallowed its cancellation: {task}"
        else:
            assert not task.cancelled(), f"caller {index} was cancelled for another"


def require_balanced(totals: Any) -> None:
    # A caller that left the waiting room is counted as ended and never as accepted.
    ended = totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
    assert ended >= totals.accepted >= totals.started, f"accepted jobs without an outcome: {totals}"
