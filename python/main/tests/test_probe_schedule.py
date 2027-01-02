"""When reads happen: the interval, coalescing, shared scheduling, and the cap."""

import asyncio

from _probe_helpers import Reader, Stubborn

from limitful import Probe, ProbeScheduler
from limitful.testing import ManualClock, settle


async def test_the_next_read_is_one_interval_after_the_previous_one_ends(
    clock: ManualClock,
) -> None:
    reader = Reader()
    reader.hold()

    async with Probe(reader, every=5.0, clock=clock):
        await clock.advance(2.0)
        reader.release()
        await settle()

        await clock.advance(4.999)
        assert reader.calls == 1
        await clock.advance(0.001)
        assert reader.calls == 2


async def test_a_failed_or_timed_out_read_keeps_the_same_interval(clock: ManualClock) -> None:
    reader = Reader()
    reader.failure = ConnectionError("down")

    async with Probe(reader, every=5.0, refresh_timeout=2.0, clock=clock):
        await settle()
        reader.failure = None
        reader.hold()
        await clock.advance(4.999)
        assert reader.calls == 1
        await clock.advance(0.001)
        assert reader.calls == 2

        await clock.advance(2.0)
        assert reader.cancelled == 1
        await clock.advance(4.999)
        assert reader.calls == 2
        await clock.advance(0.001)
        assert reader.calls == 3


# PB-007: a slow read never overlaps another one of the same probe.
# PB-008: intervals that pass during a read become one later refresh, not one each.
async def test_a_slow_read_never_overlaps_and_missed_ticks_collapse(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()

    async with Probe(reader, every=5.0, refresh_timeout=100.0, clock=clock) as probe:
        await clock.advance(23.0)
        callers = [asyncio.create_task(probe.refresh()) for _ in range(3)]
        await settle()
        assert reader.calls == 1

        reader.release()
        await asyncio.gather(*callers)
        await settle()
        assert reader.calls == 1

        await clock.advance(4.999)
        assert reader.calls == 1
        await clock.advance(0.001)
        assert reader.calls == 2
        assert reader.peak == 1


# PB-015: one scheduler, one timer; every probe keeps its own value and freshness.
async def test_probes_share_one_timer_and_keep_their_own_state(clock: ManualClock) -> None:
    quick, slow = Reader(), Reader()
    scheduler = ProbeScheduler(clock=clock)

    async with (
        scheduler,
        Probe(quick, every=5.0, fresh_for=6.0, scheduler=scheduler) as first,
        Probe(slow, every=30.0, fresh_for=40.0, scheduler=scheduler) as second,
    ):
        await settle()
        assert clock.pending_timers == 1

        slow.failure = ConnectionError("down")
        await clock.advance(30.0)

        one, two = first.current(), second.current()
        assert one is not None and one.value == 7 and one.is_fresh
        assert two is not None and two.value == 1 and two.is_fresh
        assert first.snapshot().consecutive_failures == 0
        assert second.snapshot().consecutive_failures == 1
        assert clock.pending_timers == 1
    assert clock.pending_timers == 0


# PB-016: reads follow the earliest due time, not a common grid, and a probe added
# later re-arms the timer.
async def test_reads_follow_the_earliest_due_time(clock: ManualClock) -> None:
    times: dict[str, list[float]] = {"seven": [], "three": [], "late": []}

    def reading(name: str) -> "Probe[None]":
        async def read() -> None:
            times[name].append(round(clock.now(), 3))

        every = {"seven": 7.0, "three": 3.0, "late": 0.5}[name]
        return Probe(read, every=every, scheduler=scheduler)

    scheduler = ProbeScheduler(clock=clock)
    async with reading("seven"), reading("three"):
        await clock.advance(13.0)
        async with reading("late"):
            await clock.advance(1.0)
        await clock.advance(1.0)

    assert times["three"] == [0.0, 3.0, 6.0, 9.0, 12.0, 15.0]
    assert times["seven"] == [0.0, 7.0, 14.0]
    assert times["late"] == [13.0, 13.5, 14.0]
    assert clock.pending_timers == 0


# PB-017: with no cap every due probe starts at once, and none overlaps itself.
async def test_without_a_cap_every_due_probe_starts_at_once(clock: ManualClock) -> None:
    readers = [Reader() for _ in range(5)]
    scheduler = ProbeScheduler(clock=clock)
    probes = [
        Probe(reader, every=5.0, refresh_timeout=100.0, scheduler=scheduler) for reader in readers
    ]
    async with scheduler:
        for probe in probes:
            await probe.__aenter__()
        await settle()
        for reader in readers:
            reader.hold()

        await clock.advance(5.0)
        assert [reader.active for reader in readers] == [1] * 5
        await clock.advance(20.0)

        assert [reader.calls for reader in readers] == [2] * 5
        assert [reader.peak for reader in readers] == [1] * 5
        for reader in readers:
            reader.release()


# PB-018: at the cap a due probe waits, and what it missed becomes one refresh.
async def test_at_the_cap_due_probes_wait_and_coalesce(clock: ManualClock) -> None:
    gate = asyncio.Event()
    gate.set()
    calls = [0, 0, 0, 0]
    active = 0
    peak = 0

    def reading(index: int) -> "Probe[None]":
        async def read() -> None:
            nonlocal active, peak
            calls[index] += 1
            active += 1
            peak = max(peak, active)
            try:
                await gate.wait()
            finally:
                active -= 1

        return Probe(read, every=5.0, refresh_timeout=100.0, scheduler=scheduler)

    scheduler = ProbeScheduler(max_concurrent_refreshes=2, clock=clock)
    probes = [reading(index) for index in range(4)]
    async with scheduler:
        for probe in probes:
            await probe.__aenter__()
        await settle()
        assert calls == [1, 1, 1, 1]

        gate.clear()
        await clock.advance(5.0)
        assert calls == [2, 2, 1, 1]
        assert [probe.snapshot().refreshing for probe in probes] == [True, True, False, False]

        await clock.advance(30.0)
        assert calls == [2, 2, 1, 1]

        gate.set()
        await settle()
        assert calls == [2, 2, 2, 2]
        assert peak == 2


async def test_the_cap_also_holds_for_refresh(clock: ManualClock) -> None:
    first_reader, second_reader = Reader(), Reader()
    first_reader.hold()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(first_reader, every=5.0, refresh_timeout=100.0, scheduler=scheduler)
    second = Probe(second_reader, every=5.0, scheduler=scheduler)

    one = asyncio.create_task(first.refresh())
    two = asyncio.create_task(second.refresh())
    three = asyncio.create_task(second.refresh())
    await settle()
    assert second_reader.calls == 0

    first_reader.release()
    await asyncio.gather(one, two, three)

    assert second_reader.calls == 1


async def test_a_timed_out_read_keeps_its_slot_until_it_ends(clock: ManualClock) -> None:
    stuck = Stubborn()
    waiting_reader = Reader()
    scheduler = ProbeScheduler(max_concurrent_refreshes=1, clock=clock)
    first = Probe(stuck, every=60.0, refresh_timeout=1.0, scheduler=scheduler)
    second = Probe(waiting_reader, every=60.0, scheduler=scheduler)

    async with scheduler, first, second:
        await clock.advance(5.0)
        assert stuck.cancelled == 1
        assert waiting_reader.calls == 0

        stuck.finish.set()
        await settle()
        assert waiting_reader.calls == 1
    assert clock.pending_timers == 0
