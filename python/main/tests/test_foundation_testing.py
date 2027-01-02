"""The public test helpers: `ManualClock`, `settle`, `EventRecorder`."""

import asyncio
import math

import pytest

from limitful import Clock, LimitfulEvent, ProbeRefreshed, StateChanged
from limitful.testing import EventRecorder, ManualClock, settle


def _sleeper(
    clock: ManualClock, deadline: float, woken: list[tuple[str, float]], label: str
) -> asyncio.Task[None]:
    async def run() -> None:
        await clock.sleep_until(deadline)
        woken.append((label, clock.now()))

    return asyncio.create_task(run())


def test_construction_needs_no_loop() -> None:
    clock: Clock = ManualClock(5.0)

    assert clock.now() == 5.0
    assert ManualClock().now() == 0.0


async def test_now_moves_only_when_advanced() -> None:
    clock = ManualClock()

    await settle()
    assert clock.now() == 0.0
    await clock.advance(2.5)

    assert clock.now() == 2.5


async def test_advance_fires_in_deadline_order_then_arm_order() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    tasks = [
        _sleeper(clock, 3.0, woken, "late"),
        _sleeper(clock, 1.0, woken, "early-a"),
        _sleeper(clock, 1.0, woken, "early-b"),
        _sleeper(clock, 2.0, woken, "middle"),
    ]

    await clock.advance(10.0)

    assert woken == [("early-a", 1.0), ("early-b", 1.0), ("middle", 2.0), ("late", 3.0)]
    assert clock.now() == 10.0
    assert all(task.done() for task in tasks)


async def test_advance_boundaries() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    task = _sleeper(clock, 10.0, woken, "t")

    await clock.advance(9.999)
    assert woken == []
    await clock.advance(0.001)

    assert woken == [("t", 10.0)]
    await task


async def test_repeated_small_steps_reach_the_deadline_despite_rounding() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    task = _sleeper(clock, 1.0, woken, "t")

    for _ in range(10):  # 10 x 0.1 is 0.9999999999999999 in floating point
        await clock.advance(0.1)

    assert woken == [("t", 1.0)]
    assert clock.now() >= 1.0
    await task


async def test_a_timer_armed_during_a_wake_up_fires_in_the_same_call() -> None:
    clock = ManualClock()
    woken: list[float] = []

    async def periodic() -> None:
        while True:
            await clock.sleep_until(clock.now() + 1.0)
            woken.append(clock.now())

    task = asyncio.create_task(periodic())

    await clock.advance(3.5)

    assert woken == [1.0, 2.0, 3.0]
    assert clock.now() == 3.5
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_advance_settles_first_so_new_tasks_have_armed() -> None:
    clock = ManualClock()
    done = asyncio.Event()

    async def late_armer() -> None:
        for _ in range(5):
            await asyncio.sleep(0)
        await clock.sleep_until(1.0)
        done.set()

    task = asyncio.create_task(late_armer())

    await clock.advance(1.0)

    assert done.is_set()
    await task


async def test_advance_settles_after_the_last_step() -> None:
    clock = ManualClock()
    seen: list[int] = []

    async def chain() -> None:
        await clock.sleep_until(1.0)
        for step in range(5):
            await asyncio.sleep(0)
            seen.append(step)

    task = asyncio.create_task(chain())

    await clock.advance(1.0)

    assert seen == [0, 1, 2, 3, 4]
    assert task.done()


async def test_a_past_deadline_returns_without_advancing() -> None:
    clock = ManualClock(4.0)

    await clock.sleep_until(4.0)
    await clock.sleep_until(1.0)

    assert clock.now() == 4.0
    assert clock.pending_timers == 0


async def test_a_cancelled_sleeper_is_removed() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    cancelled = _sleeper(clock, 1.0, woken, "cancelled")
    kept = _sleeper(clock, 2.0, woken, "kept")
    await settle()
    assert clock.pending_timers == 2

    cancelled.cancel()
    await settle()
    assert clock.pending_timers == 1
    await clock.advance(5.0)

    assert woken == [("kept", 2.0)]
    assert clock.pending_timers == 0
    await kept
    with pytest.raises(asyncio.CancelledError):
        await cancelled


async def test_a_sleeper_cancelled_by_an_earlier_wake_up_does_not_fire() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    later = _sleeper(clock, 2.0, woken, "later")

    async def canceller() -> None:
        await clock.sleep_until(1.0)
        later.cancel()

    task = asyncio.create_task(canceller())

    await clock.advance(5.0)

    assert woken == []
    assert later.cancelled()
    await task


async def test_cancelling_after_the_deadline_fired_still_cancels_the_sleeper() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []

    async def first() -> None:
        await clock.sleep_until(1.0)
        second.cancel()

    # Armed first, so it wakes first and cancels a sleeper whose timer has already fired.
    task = asyncio.create_task(first())
    await settle()
    second = _sleeper(clock, 1.0, woken, "second")

    await clock.advance(1.0)

    await task
    assert second.cancelled()
    assert woken == []
    assert clock.pending_timers == 0


@pytest.mark.parametrize("seconds", [-0.001, math.inf, math.nan])
async def test_advance_refuses_to_go_backwards_or_to_infinity(seconds: float) -> None:
    with pytest.raises(ValueError, match="seconds"):
        await ManualClock().advance(seconds)


async def test_sleeping_until_not_a_number_is_refused() -> None:
    with pytest.raises(ValueError, match="deadline"):
        await ManualClock().sleep_until(math.nan)


async def test_advance_zero_fires_nothing_early() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    task = _sleeper(clock, 0.001, woken, "t")

    await clock.advance(0.0)

    assert woken == []
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_settle_runs_chains_of_tasks_and_callbacks() -> None:
    seen: list[int] = []
    loop = asyncio.get_running_loop()

    def again(depth: int) -> None:
        seen.append(depth)
        if depth < 50:
            loop.call_soon(again, depth + 1)

    loop.call_soon(again, 0)

    await settle()

    assert seen == list(range(51))


async def test_settle_does_not_wait_for_pending_futures_or_move_time() -> None:
    gate = asyncio.Event()
    clock = ManualClock()
    waiter = asyncio.create_task(gate.wait())

    await settle()

    assert not waiter.done()
    assert clock.now() == 0.0
    gate.set()
    await waiter


async def test_settle_gives_up_on_a_loop_that_never_idles(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("limitful.testing._MAX_PASSES", 20)

    async def spin() -> None:
        while True:
            await asyncio.sleep(0)

    task = asyncio.create_task(spin())
    try:
        with pytest.raises(RuntimeError, match="idle"):
            await settle()
    finally:
        task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task


async def test_settle_on_a_loop_without_a_ready_queue(monkeypatch: pytest.MonkeyPatch) -> None:
    # As on uvloop, whose ready queue cannot be read.
    monkeypatch.setattr("limitful.testing._ready_queue", lambda _loop: None)
    seen: list[int] = []

    async def job() -> None:
        for step in range(10):
            await asyncio.sleep(0)
            seen.append(step)

    task = asyncio.create_task(job())

    await settle()

    assert seen == list(range(10))
    await task


def test_event_recorder_keeps_and_filters() -> None:
    recorder = EventRecorder()
    first = StateChanged("s", 0.0, "running", "draining")
    second = ProbeRefreshed("s", 0.0, 1, 0.1)

    recorder(first)
    recorder(second)

    assert recorder.events == [first, second]
    assert recorder.of_type(StateChanged) == [first]
    assert recorder.of_type(LimitfulEvent) == [first, second]


def test_event_recorder_hands_out_copies() -> None:
    recorder = EventRecorder()
    recorder(StateChanged("s", 0.0, "running", "draining"))

    recorder.events.clear()

    assert len(recorder.events) == 1


async def _chain(seen: list[int], length: int) -> None:
    for step in range(length):
        await asyncio.sleep(0)
        seen.append(step)


async def test_two_settles_at_once_both_finish() -> None:
    first: list[int] = []
    second: list[int] = []

    async def run(seen: list[int], length: int) -> None:
        task = asyncio.create_task(_chain(seen, length))
        await settle()
        await task

    await asyncio.gather(run(first, 3), run(second, 30))

    assert (len(first), len(second)) == (3, 30)


async def test_a_settle_still_waits_for_work_while_another_settles() -> None:
    seen: list[int] = []
    work = asyncio.create_task(_chain(seen, 20))
    other = asyncio.create_task(settle())

    await settle()

    assert len(seen) == 20
    await asyncio.gather(work, other)


async def test_a_cancelled_settle_does_not_count_afterwards() -> None:
    other = asyncio.create_task(settle())
    await asyncio.sleep(0)
    other.cancel()
    seen: list[int] = []
    work = asyncio.create_task(_chain(seen, 10))

    await settle()

    assert len(seen) == 10
    await work
    with pytest.raises(asyncio.CancelledError):
        await other


async def test_a_task_woken_by_advance_can_settle() -> None:
    clock = ManualClock()
    seen: list[int] = []

    async def woken() -> None:
        await clock.sleep_until(1.0)
        work = asyncio.create_task(_chain(seen, 10))
        await settle()
        seen.append(len(seen))
        await work

    task = asyncio.create_task(woken())

    await clock.advance(1.0)

    assert seen == [*range(10), 10]
    assert task.done()


async def test_two_clocks_can_advance_at_once() -> None:
    first, second = ManualClock(), ManualClock()

    await asyncio.gather(first.advance(1.0), second.advance(2.0))

    assert (first.now(), second.now()) == (1.0, 2.0)


async def test_one_clock_refuses_two_advances_at_once() -> None:
    clock = ManualClock()
    first = asyncio.create_task(clock.advance(1.0))
    await asyncio.sleep(0)

    with pytest.raises(RuntimeError, match="advance is already running"):
        await clock.advance(1.0)
    await first
    await clock.advance(1.0)

    assert clock.now() == 2.0


async def test_a_cancelled_advance_frees_the_clock() -> None:
    clock = ManualClock()
    first = asyncio.create_task(clock.advance(1.0))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first

    await clock.advance(1.0)

    assert clock.now() == 1.0


@pytest.mark.parametrize(("step", "steps"), [(0.1, 10), (0.001, 1000)])
async def test_small_steps_reach_a_deadline_at_a_large_time(step: float, steps: int) -> None:
    start = 1.7e9
    clock = ManualClock(start)
    woken: list[tuple[str, float]] = []
    task = _sleeper(clock, start + 1.0, woken, "t")

    for _ in range(steps):
        await clock.advance(step)

    assert woken == [("t", start + 1.0)]
    assert clock.now() >= start + 1.0
    await task


async def test_the_tolerance_grows_with_the_magnitude_of_the_time() -> None:
    start = 1.7e9
    clock = ManualClock(start)
    woken: list[tuple[str, float]] = []
    # One representable step above the target: about 2.4e-7 s, as float sums produce.
    deadline = math.nextafter(start + 1.0, math.inf)
    task = _sleeper(clock, deadline, woken, "t")

    await clock.advance(1.0)

    assert woken == [("t", deadline)]
    await task


async def test_cancelling_a_middle_sleeper_keeps_the_wake_order() -> None:
    clock = ManualClock()
    woken: list[tuple[str, float]] = []
    # Armed in this order, dropping "2" leaves a broken heap unless it is repaired.
    tasks = {
        deadline: _sleeper(clock, float(deadline), woken, str(deadline))
        for deadline in (1, 2, 4, 5, 3, 6)
    }
    await settle()

    tasks[2].cancel()
    await settle()
    await clock.advance(10.0)

    assert woken == [("1", 1.0), ("3", 3.0), ("4", 4.0), ("5", 5.0), ("6", 6.0)]


async def test_an_advance_cancelled_part_way_leaves_time_where_it_stopped() -> None:
    clock = ManualClock()
    advancing: asyncio.Task[None]

    async def cancel_at_one() -> None:
        await clock.sleep_until(1.0)
        advancing.cancel()

    canceller = asyncio.create_task(cancel_at_one())
    advancing = asyncio.create_task(clock.advance(5.0))
    with pytest.raises(asyncio.CancelledError):
        await advancing
    assert clock.now() == 1.0

    await clock.advance(2.0)

    assert clock.now() == 3.0
    await canceller


@pytest.mark.parametrize("start", [math.nan, math.inf])
def test_the_start_time_must_be_finite(start: float) -> None:
    with pytest.raises(ValueError, match="start"):
        ManualClock(start)
