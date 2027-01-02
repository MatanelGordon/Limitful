"""What a probe holds: absence, publication, freshness, and construction."""

import asyncio
import math
from datetime import timedelta
from typing import Any, assert_type

import pytest
from _probe_helpers import Reader, other_tasks

from limitful import (
    LimitfulEvent,
    Probe,
    ProbeScheduler,
    ProbeSnapshot,
    ProbeValue,
)
from limitful.testing import ManualClock, settle


# PB-001: before the first successful refresh there is no value.
async def test_there_is_no_value_before_the_first_read(clock: ManualClock) -> None:
    probe = Probe(Reader(), every=5.0, clock=clock)

    assert probe.current() is None
    assert probe.snapshot() == ProbeSnapshot(
        current=None,
        last_attempt_at=None,
        last_failure=None,
        consecutive_failures=0,
        refreshing=False,
    )


# PB-001: a read in flight, and a failed first read, still give no value.
async def test_a_failing_first_read_never_invents_a_value(clock: ManualClock) -> None:
    reader = Reader()
    reader.hold()
    reader.failure = ConnectionError("down")

    async with Probe(reader, every=5.0, clock=clock) as probe:
        await settle()
        assert probe.current() is None
        assert probe.snapshot().refreshing

        reader.release()
        await settle()

        assert probe.current() is None
        snapshot = probe.snapshot()
        assert snapshot.current is None
        assert snapshot.consecutive_failures == 1
        assert not snapshot.refreshing


# No background work before first use: constructing reads nothing and arms nothing.
async def test_construction_starts_nothing(clock: ManualClock) -> None:
    reader = Reader()

    Probe(reader, every=5.0, clock=clock)
    Probe(reader, every=5.0, scheduler=ProbeScheduler(clock=clock))
    await clock.advance(60.0)

    assert reader.calls == 0
    assert clock.pending_timers == 0
    assert other_tasks() == set()


def test_construction_needs_no_event_loop() -> None:
    assert Probe(Reader(), every=5.0).current() is None


# PB-002: the first refresh starts on creation, which in Python is entering (PY-019).
async def test_entering_reads_at_once(clock: ManualClock) -> None:
    reader = Reader()

    async with Probe(reader, every=5.0, clock=clock) as probe:
        await settle()

        assert reader.calls == 1
        assert_type(probe.current(), ProbeValue[int] | None)
        assert_type(probe.snapshot(), ProbeSnapshot[int])
        assert probe.current() == ProbeValue(
            value=1, is_fresh=True, sampled_at=0.0, age=0.0, generation=1
        )


async def test_a_probe_works_on_the_default_loop_clock() -> None:
    async with Probe(Reader(), every=1000.0) as probe:
        await probe.refresh()

        current = probe.current()
        assert current is not None and current.value == 1 and current.is_fresh


# PB-003: a success publishes value and times, clears the failure, adds one generation.
async def test_a_success_publishes_everything_at_once(clock: ManualClock) -> None:
    reader = Reader()
    reader.failure = ConnectionError("down")

    async with Probe(reader, every=5.0, refresh_timeout=30.0, clock=clock) as probe:
        await settle()
        reader.failure = None
        reader.hold()
        await clock.advance(5.0)
        await clock.advance(2.0)
        assert probe.snapshot().last_failure is not None

        reader.release()
        await settle()

        assert probe.snapshot() == ProbeSnapshot(
            current=ProbeValue(value=2, is_fresh=True, sampled_at=7.0, age=0.0, generation=1),
            last_attempt_at=5.0,
            last_failure=None,
            consecutive_failures=0,
            refreshing=False,
        )
        await clock.advance(5.0)
        current = probe.current()
        assert current is not None and current.generation == 2


# PB-004: a failure updates the attempt and the failure, and keeps the value.
# PB-005: current() returns the last good value while the source is failing.
async def test_a_failure_keeps_the_value_and_counts_the_streak(clock: ManualClock) -> None:
    reader = Reader()
    first_error, second_error = ConnectionError("one"), ConnectionError("two")

    async with Probe(reader, every=5.0, fresh_for=100.0, clock=clock) as probe:
        await settle()
        reader.failure = first_error
        await clock.advance(5.0)

        snapshot = probe.snapshot()
        assert snapshot.current == ProbeValue(
            value=1, is_fresh=True, sampled_at=0.0, age=5.0, generation=1
        )
        assert snapshot.last_attempt_at == 5.0
        assert snapshot.last_failure is first_error
        assert snapshot.consecutive_failures == 1

        reader.failure = second_error
        await clock.advance(5.0)
        snapshot = probe.snapshot()
        assert snapshot.last_failure is second_error
        assert snapshot.consecutive_failures == 2
        assert probe.current() == snapshot.current

        reader.failure = None
        await clock.advance(5.0)
        recovered = probe.snapshot()
        assert recovered.consecutive_failures == 0
        assert recovered.last_failure is None
        assert recovered.current is not None and recovered.current.generation == 2


# PB-005: a stale value is still returned, marked stale, never dropped.
# PB-006: is_fresh changes exactly at the freshness boundary.
async def test_freshness_ends_just_after_fresh_for(clock: ManualClock) -> None:
    reader = Reader()

    async with Probe(reader, every=5.0, fresh_for=12.0, clock=clock) as probe:
        await settle()
        reader.failure = ConnectionError("down")
        await clock.advance(11.999)
        current = probe.current()
        assert current is not None and current.is_fresh

        await clock.advance(0.001)
        current = probe.current()
        assert current is not None and current.is_fresh
        assert current.age == pytest.approx(12.0)

        await clock.advance(0.001)
        current = probe.current()
        assert current is not None and not current.is_fresh
        assert current.value == 1
        assert current.age == pytest.approx(12.001)

        await clock.advance(1000.0)
        current = probe.current()
        assert current is not None and current.value == 1 and not current.is_fresh


async def test_fresh_for_defaults_to_one_and_a_half_intervals(clock: ManualClock) -> None:
    reader = Reader()

    async with Probe(reader, every=10.0, clock=clock) as probe:
        await settle()
        reader.failure = ConnectionError("down")

        await clock.advance(15.0)
        current = probe.current()
        assert current is not None and current.is_fresh

        await clock.advance(0.001)
        current = probe.current()
        assert current is not None and not current.is_fresh


# The example on the Probe page, kept as a tested one.
async def test_the_page_example_failure_keeps_the_value_until_stale(clock: ManualClock) -> None:
    readings: list[int | Exception] = [10, ConnectionError("down"), ConnectionError("down")]

    async def read() -> int:
        value = readings.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    async with Probe(read, every=5.0, fresh_for=12.0, clock=clock) as probe:
        await settle()
        first = probe.current()
        assert first is not None and first.value == 10 and first.is_fresh

        await clock.advance(5.0)
        await clock.advance(5.0)
        current = probe.current()
        assert current is not None and current.value == 10 and current.is_fresh

        await clock.advance(2.001)
        current = probe.current()
        assert current is not None and not current.is_fresh
        assert probe.snapshot().consecutive_failures == 2


# PB-010: a reader sees the whole old state or the whole new one.
# OB-005: a held snapshot does not change.
async def test_snapshots_are_whole_and_frozen(clock: ManualClock) -> None:
    reader = Reader()
    seen: list[ProbeSnapshot[int]] = []

    async with Probe(reader, every=5.0, fresh_for=100.0, clock=clock) as probe:
        probe.subscribe(lambda _event: seen.append(probe.snapshot()))
        await settle()
        old = probe.snapshot()
        reader.hold()
        await clock.advance(5.0)

        during = probe.snapshot()
        assert during.refreshing
        assert during.current is not None and during.current.generation == 1
        assert during.last_attempt_at == 5.0
        assert during.consecutive_failures == 0

        reader.release()
        await settle()
        reader.failure = ConnectionError("down")
        await clock.advance(5.0)

        assert old.current == ProbeValue(
            value=1, is_fresh=True, sampled_at=0.0, age=0.0, generation=1
        )
        assert old.consecutive_failures == 0 and not old.refreshing
        _, success, failure = seen
        assert success.current is not None and success.current.value == 2
        assert success.current.generation == 2 and success.current.sampled_at == 5.0
        assert success.consecutive_failures == 0 and not success.refreshing
        assert failure.consecutive_failures == 1 and not failure.refreshing
        assert failure.current is not None and failure.current.value == 2


# PB-011: the read runs outside probe synchronization and may read the probe.
async def test_the_read_may_look_at_its_own_probe(clock: ManualClock) -> None:
    observed: list[int | None] = []
    probes: list[Probe[int]] = []

    async def read() -> int:
        current = probes[0].current()
        observed.append(None if current is None else current.value)
        assert probes[0].snapshot().refreshing
        return len(observed)

    probe = Probe(read, every=5.0, clock=clock)
    probes.append(probe)
    async with probe:
        await clock.advance(5.0)

        assert observed == [None, 1]
        assert probe.snapshot().consecutive_failures == 0


# PB-012: by default only the latest successful value is retained.
async def test_only_the_latest_value_is_kept(clock: ManualClock) -> None:
    async with Probe(Reader(), every=1.0, clock=clock) as probe:
        await clock.advance(9.0)

        current = probe.current()
        assert current is not None and current.value == 10 and current.generation == 10


# PB-014: a non-positive interval fails construction with an actionable message.
@pytest.mark.parametrize("option", ["every", "fresh_for", "refresh_timeout"])
@pytest.mark.parametrize("value", [0, -1.0, timedelta(0), math.inf, math.nan])
def test_a_duration_that_is_not_positive_is_refused(option: str, value: object) -> None:
    options: dict[str, Any] = {"every": 5.0, option: value}

    with pytest.raises(ValueError, match=f"{option} must be positive"):
        Probe(Reader(), **options)


@pytest.mark.parametrize("value", [True, "5"])
def test_a_duration_of_the_wrong_type_is_refused(value: object) -> None:
    with pytest.raises(TypeError, match="every"):
        Probe(Reader(), every=value)  # type: ignore[arg-type]  # the untyped caller's mistake


def test_durations_may_be_timedeltas() -> None:
    Probe(
        Reader(),
        every=timedelta(seconds=5),
        fresh_for=timedelta(seconds=20),
        refresh_timeout=timedelta(seconds=1),
    )


@pytest.mark.parametrize(("limit", "kind"), [(0, ValueError), (-1, ValueError), (True, TypeError)])
def test_a_bad_refresh_cap_is_refused(limit: int, kind: type[Exception]) -> None:
    with pytest.raises(kind, match="max_concurrent_refreshes"):
        ProbeScheduler(max_concurrent_refreshes=limit)


def test_a_read_that_cannot_be_called_is_refused() -> None:
    with pytest.raises(TypeError, match="read"):
        Probe(3, every=5.0)  # type: ignore[arg-type]  # the untyped caller's mistake


def test_a_scheduler_of_the_wrong_type_is_refused() -> None:
    with pytest.raises(TypeError, match="scheduler"):
        Probe(Reader(), every=5.0, scheduler=object())  # type: ignore[arg-type]  # the untyped caller's mistake


def test_a_second_clock_beside_the_schedulers_is_refused() -> None:
    clock = ManualClock()
    scheduler = ProbeScheduler(clock=clock)

    Probe(Reader(), every=5.0, scheduler=scheduler, clock=clock)
    with pytest.raises(ValueError, match="clock"):
        Probe(Reader(), every=5.0, scheduler=scheduler, clock=ManualClock())


async def test_a_probe_keeps_time_by_its_schedulers_clock() -> None:
    clock = ManualClock(start=50.0)

    async with Probe(Reader(), every=5.0, scheduler=ProbeScheduler(clock=clock)) as probe:
        await settle()

        current = probe.current()
        assert current is not None and current.sampled_at == 50.0


def test_names_are_given_or_generated() -> None:
    assert Probe(Reader(), every=1.0, name="database").name == "database"
    assert Probe(Reader(), every=1.0).name.startswith("probe-")


# OB-002: without a listener nothing changes.
# OB-003: a listener that raises does not break the probe.
async def test_a_raising_listener_is_isolated(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    def broken(_event: LimitfulEvent) -> None:
        raise RuntimeError("listener")

    async with Probe(Reader(), every=5.0, clock=clock) as probe:
        probe.subscribe(broken)
        await settle()
        await clock.advance(5.0)

        current = probe.current()
        assert current is not None and current.value == 2
        assert len(loop_errors) == 2
        loop_errors.clear()


async def test_current_is_readable_from_inside_a_listener_task() -> None:
    clock = ManualClock()
    async with Probe(Reader(), every=5.0, clock=clock) as probe:
        refreshed: list[asyncio.Task[None]] = []

        def again(_event: LimitfulEvent) -> None:
            if not refreshed:
                refreshed.append(asyncio.get_running_loop().create_task(probe.refresh()))

        probe.subscribe(again)
        await settle()

        current = probe.current()
        assert current is not None and current.value == 2
        assert refreshed[0].done()
