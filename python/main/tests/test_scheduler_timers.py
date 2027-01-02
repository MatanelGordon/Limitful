"""Many deadlines on one sleeping task."""

import asyncio
from functools import partial
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import RateController, TimedOutError
from limitful._scheduler._timers import Timers
from limitful.testing import ManualClock, settle


async def test_callbacks_run_in_deadline_then_arming_order(clock: ManualClock) -> None:
    timers = Timers(clock)
    fired: list[str] = []
    for when, name in [(5, "c"), (2, "a"), (5, "d"), (3, "b")]:
        timers.call_at(when, partial(fired.append, name))
    await settle()
    assert clock.pending_timers == 1
    await clock.advance(5)
    assert fired == ["a", "b", "c", "d"]
    assert clock.pending_timers == 0
    await timers.aclose()


async def test_cancelled_callbacks_do_not_run_or_accumulate(clock: ManualClock) -> None:
    timers = Timers(clock)
    fired: list[str] = []
    keep = timers.call_at(1_000, partial(fired.append, "keep"))
    for n in range(500):
        handle = timers.call_at(10 + n, partial(fired.append, "dropped"))
        handle.cancel()
        handle.cancel()
    assert len(timers._heap) <= 40  # type: ignore[reportPrivateUsage]  # churn stays bounded
    await clock.advance(1_000)
    assert fired == ["keep"]
    keep.cancel()  # after it ran
    await timers.aclose()


async def test_a_callback_armed_by_a_callback_waits_its_turn(clock: ManualClock) -> None:
    timers = Timers(clock)
    fired: list[str] = []

    def first() -> None:
        fired.append("first")
        timers.call_at(clock.now(), partial(fired.append, "armed while firing"))

    timers.call_at(1, first)
    await clock.advance(1)
    assert fired == ["first", "armed while firing"]
    await timers.aclose()


async def test_a_raising_callback_is_reported_and_the_rest_still_run(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    timers = Timers(clock)
    fired: list[str] = []

    def broken() -> None:
        raise ZeroDivisionError

    timers.call_at(1, broken)
    timers.call_at(1, partial(fired.append, "next"))
    await clock.advance(1)
    assert fired == ["next"]
    assert [type(context["exception"]) for context in loop_errors] == [ZeroDivisionError]
    loop_errors.clear()
    await timers.aclose()


async def test_a_raising_clock_is_reported(loop_errors: list[dict[str, Any]]) -> None:
    class Broken(ManualClock):
        async def sleep_until(self, deadline: float) -> None:
            raise OSError("no clock")

    timers = Timers(Broken())
    timers.call_at(1, lambda: None)
    await settle()
    assert "sleep_until" in loop_errors[0]["message"]
    loop_errors.clear()
    await timers.aclose()


async def test_aclose_leaves_nothing_behind(clock: ManualClock) -> None:
    timers = Timers(clock)
    fired: list[str] = []
    timers.call_at(9, partial(fired.append, "never"))
    timers.call_at(4, partial(fired.append, "never"))  # replaces the sleeper
    await timers.aclose()
    await clock.advance(20)
    assert fired == []
    assert clock.pending_timers == 0
    assert len(asyncio.all_tasks()) == 1


async def test_an_eager_task_factory_cannot_fire_a_due_timer_early_or_never() -> None:
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("eager tasks arrived in Python 3.12")

    class Immediate(ManualClock):
        async def sleep_until(self, deadline: float) -> None:
            if deadline > self.now():
                await super().sleep_until(deadline)

    loop = asyncio.get_running_loop()
    loop.set_task_factory(factory)
    try:
        timers = Timers(Immediate())
        fired: list[str] = []
        timers.call_at(0, partial(fired.append, "due"))
        assert fired == []  # never inside the call that armed it
        await settle()
        assert fired == ["due"]
        await timers.aclose()
    finally:
        loop.set_task_factory(None)


async def test_timeouts_survive_a_cancel_all_tasks_sweep(clock: ManualClock) -> None:
    """A sweep that cancels every other task also hits the timer task. A job that
    absorbs its cancellation must still meet its execution timeout afterwards."""
    controller = RateController(1, execution_timeout=3, clock=clock)
    hits: list[str] = []
    release = asyncio.Event()

    async def careless() -> None:
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                hits.append("cancelled")
                if len(hits) > 1:
                    raise

    call = asyncio.create_task(controller.run(careless))
    await settle()
    for task in asyncio.all_tasks():
        if task not in (asyncio.current_task(), call):
            task.cancel()
    await settle()
    assert hits == ["cancelled"]
    await clock.advance(4)
    assert len(hits) == 2, "execution_timeout never fires again"
    release.set()
    with pytest.raises(TimedOutError):
        await call
    await controller.aclose()


async def test_a_timer_task_lost_to_a_raising_clock_is_replaced_at_the_next_change(
    loop_errors: list[dict[str, Any]],
) -> None:
    class Flaky(ManualClock):
        failing = True

        async def sleep_until(self, deadline: float) -> None:
            if self.failing:
                self.failing = False
                raise OSError("no clock")
            await super().sleep_until(deadline)

    clock = Flaky()
    timers = Timers(clock)
    fired: list[str] = []
    timers.call_at(5, partial(fired.append, "first"))
    await settle()
    assert len(loop_errors) == 1
    loop_errors.clear()
    timers.call_at(9, partial(fired.append, "second"))  # later than the lost wake-up
    await clock.advance(9)
    assert fired == ["first", "second"]
    await timers.aclose()


async def test_a_swept_timer_task_with_nothing_left_to_do_stays_gone(
    clock: ManualClock,
) -> None:
    timers = Timers(clock)
    handle = timers.call_at(5, lambda: None)
    await settle()
    for task in asyncio.all_tasks():
        if task is not asyncio.current_task():
            task.cancel()
    handle.cancel()
    await settle()
    assert len(asyncio.all_tasks()) == 1
    await timers.aclose()
