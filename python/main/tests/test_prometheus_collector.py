"""`LimitfulCollector`: snapshots are copied on the loop, and a scrape only reads the copy."""

import asyncio
import threading
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pytest
from _prometheus_helpers import FakeTarget, exposition, samples
from prometheus_client import CollectorRegistry

from limitful import (
    AccumulatorSnapshot,
    AsyncAccumulator,
    DeferredRetryQueue,
    Group,
    GroupedRateController,
    InMemorySynchronization,
    Probe,
    ProviderSnapshot,
    RateController,
    RetryPolicy,
    StateChanged,
)
from limitful._accumulator._values import Totals
from limitful._groups._table import DynamicSnapshot
from limitful._probe import ProbeSnapshot
from limitful._retry._deferred import DeferredSnapshot, DeferredTotals
from limitful.prometheus import LimitfulCollector
from limitful.testing import EventRecorder, ManualClock, settle

_METRICS = (
    "limitful_in_flight",
    "limitful_queued",
    "limitful_waiting",
    "limitful_effective_limit",
    "limitful_jobs_total",
    "limitful_snapshot_age_seconds",
)


def _names(collector: LimitfulCollector) -> set[str]:
    return {sample.name for family in collector.collect() for sample in family.samples}


async def test_a_rate_controller_is_exposed_with_every_metric(clock: ManualClock) -> None:
    gate = asyncio.Event()
    async with RateController(2, max_queued=5, name="search", clock=clock) as search:
        jobs = [asyncio.ensure_future(search.run(gate.wait)) for _ in range(3)]
        await settle()
        async with LimitfulCollector([search], clock=clock) as collector:
            values = samples(collector)
            gate.set()
        await asyncio.gather(*jobs)

    assert values == {
        ("limitful_in_flight", "search"): 2,
        ("limitful_queued", "search"): 1,
        ("limitful_waiting", "search"): 0,
        ("limitful_effective_limit", "search"): 2,
        ("limitful_jobs_total", "search", "succeeded"): 0,
        ("limitful_jobs_total", "search", "failed"): 0,
        ("limitful_jobs_total", "search", "rejected"): 0,
        ("limitful_jobs_total", "search", "cancelled"): 0,
        ("limitful_jobs_total", "search", "timed-out"): 0,
        ("limitful_snapshot_age_seconds", "search"): 0.0,
    }


async def test_the_copy_is_renewed_every_period_and_ages_in_between(clock: ManualClock) -> None:
    async def work() -> None:
        return None

    async with (
        RateController(2, name="search", clock=clock) as search,
        LimitfulCollector([search], every=10.0, clock=clock) as collector,
    ):
        await search.run(work)

        await clock.advance(9.5)
        before = samples(collector)
        await clock.advance(0.5)
        after = samples(collector)
        await clock.advance(10.0)
        later = samples(collector)

    assert before["limitful_jobs_total", "search", "succeeded"] == 0
    assert before["limitful_snapshot_age_seconds", "search"] == 9.5
    assert after["limitful_jobs_total", "search", "succeeded"] == 1
    assert after["limitful_snapshot_age_seconds", "search"] == 0.0
    assert later["limitful_snapshot_age_seconds", "search"] == 0.0


async def test_the_default_period_is_five_seconds(clock: ManualClock) -> None:
    target = FakeTarget("a")
    async with LimitfulCollector([target], clock=clock):
        await clock.advance(4.9)
        assert len(target.threads) == 1
        await clock.advance(0.1)
        assert len(target.threads) == 2


async def test_the_period_may_be_a_timedelta(clock: ManualClock) -> None:
    target = FakeTarget("a")
    async with LimitfulCollector([target], every=timedelta(seconds=2), clock=clock):
        await clock.advance(2.0)
        assert len(target.threads) == 2


@pytest.mark.parametrize("every", [0, -1.0, float("inf"), float("nan"), timedelta(0)])
def test_a_period_that_is_not_positive_and_finite_is_refused(every: float) -> None:
    with pytest.raises(ValueError, match="every"):
        LimitfulCollector([], every=every)


def test_two_targets_with_one_name_are_refused() -> None:
    with pytest.raises(ValueError, match="'mail'"):
        LimitfulCollector([FakeTarget("mail"), FakeTarget("mail")])


@pytest.mark.parametrize("target", [object(), 3, "payments"])
def test_a_target_without_a_name_and_a_snapshot_is_refused(target: Any) -> None:
    with pytest.raises(TypeError, match="snapshot"):
        LimitfulCollector([target])


async def test_the_targets_are_fixed_at_construction(clock: ManualClock) -> None:
    targets = [FakeTarget("a")]
    collector = LimitfulCollector(targets, clock=clock)
    targets.append(FakeTarget("b"))
    async with collector:
        assert {key[1] for key in samples(collector)} == {"a"}


# -- the scrape thread --------------------------------------------------------------


def _scrape_from_another_thread(
    collector: LimitfulCollector,
) -> dict[tuple[str, ...], float]:
    """Scrape on a second thread while this one, the loop's, is blocked in `join`."""
    seen: list[dict[tuple[str, ...], float]] = []
    scraper = threading.Thread(target=lambda: seen.append(samples(collector)))
    scraper.start()
    scraper.join(timeout=30)
    assert not scraper.is_alive(), "the scrape needed the event loop"
    return seen[0]


async def test_a_scrape_while_the_loop_is_blocked_reads_the_cached_values(
    clock: ManualClock,
) -> None:
    gate = asyncio.Event()
    async with (
        RateController(1, name="search", clock=clock) as search,
        LimitfulCollector([search], clock=clock) as collector,
    ):
        job = asyncio.ensure_future(search.run(gate.wait))
        await settle()
        assert search.snapshot().in_flight == 1

        values = _scrape_from_another_thread(collector)
        gate.set()
        await job

    assert values["limitful_in_flight", "search"] == 0


async def test_snapshot_is_only_ever_called_on_the_loop_thread(clock: ManualClock) -> None:
    target = FakeTarget("a")
    loop_thread = threading.get_ident()
    async with LimitfulCollector([target], every=1.0, clock=clock) as collector:
        _scrape_from_another_thread(collector)
        await clock.advance(1.0)
        _scrape_from_another_thread(collector)

    assert target.threads == [loop_thread, loop_thread]


async def test_the_default_clock_can_be_read_from_the_scrape_thread() -> None:
    async with LimitfulCollector([FakeTarget("a")]) as collector:
        values = _scrape_from_another_thread(collector)

    assert 0.0 <= values["limitful_snapshot_age_seconds", "a"] < 30.0


# -- which metrics a target emits ---------------------------------------------------


async def test_a_controller_without_a_concurrency_limit_reports_its_effective_limit(
    clock: ManualClock,
) -> None:
    @dataclass(frozen=True)
    class Throughput:  # the fields of `ThroughputControllerSnapshot` that matter here
        in_flight: int
        queued: int
        waiting_for_queue: int
        effective_limit: int
        totals: Totals

    snapshot = Throughput(3, 4, 5, 100, Totals(20, 19, 10, 2, 7, 1, 6))
    async with LimitfulCollector([FakeTarget("sms", snapshot)], clock=clock) as collector:
        values = samples(collector)

    assert values == {
        ("limitful_in_flight", "sms"): 3,
        ("limitful_queued", "sms"): 4,
        ("limitful_waiting", "sms"): 5,
        ("limitful_effective_limit", "sms"): 100,
        ("limitful_jobs_total", "sms", "succeeded"): 10,
        ("limitful_jobs_total", "sms", "failed"): 2,
        ("limitful_jobs_total", "sms", "rejected"): 7,
        ("limitful_jobs_total", "sms", "cancelled"): 1,
        ("limitful_jobs_total", "sms", "timed-out"): 6,
        ("limitful_snapshot_age_seconds", "sms"): 0.0,
    }


async def test_an_accumulator_reports_only_what_its_snapshot_has(clock: ManualClock) -> None:
    snapshot = AccumulatorSnapshot(
        queued=7,
        current_batch_size=3,
        in_flight_batches=2,
        totals=Totals(9, 8, 1, 0, 0, 0, 0),
        queued_weight=None,
    )
    async with LimitfulCollector([FakeTarget("rows", snapshot)], clock=clock) as collector:
        values = samples(collector)
        # Batches in flight are not jobs in flight.
        assert _names(collector) == {
            "limitful_queued",
            "limitful_jobs_total",
            "limitful_snapshot_age_seconds",
        }

    assert values["limitful_queued", "rows"] == 7


@pytest.mark.parametrize(
    ("snapshot", "metrics"),
    [
        (
            DeferredSnapshot(2, 1, 10, DeferredTotals(3, 3, 1, 0, 0, 0, 0)),
            {"limitful_jobs_total", "limitful_snapshot_age_seconds"},
        ),
        (ProbeSnapshot(None, None, None, 0, False), {"limitful_snapshot_age_seconds"}),
        (ProviderSnapshot("local", "healthy", 1, ()), {"limitful_snapshot_age_seconds"}),
        (DynamicSnapshot(2, 2, 0, 2, 0, 0, 8), {"limitful_snapshot_age_seconds"}),
    ],
    ids=["deferred", "probe", "provider", "dynamic"],
)
async def test_a_snapshot_without_a_field_emits_no_metric_for_it(
    clock: ManualClock, snapshot: object, metrics: set[str]
) -> None:
    async with LimitfulCollector([FakeTarget("x", snapshot)], clock=clock) as collector:
        assert _names(collector) == metrics


async def test_a_grouped_controller_is_exposed_as_the_sum_of_its_groups(
    clock: ManualClock,
) -> None:
    gate = asyncio.Event()

    async def work() -> None:
        return None

    async with GroupedRateController(
        groups={
            "tenant-a": Group(concurrency=1, max_queued=1),
            "tenant-b": Group(concurrency=1, max_queued=2, queue_wait_timeout=5.0),
        },
        name="tenants",
        clock=clock,
    ) as tenants:
        await tenants.run(work, group="tenant-a")
        jobs = [asyncio.ensure_future(tenants.run(gate.wait, group="tenant-a")) for _ in range(3)]
        jobs += [asyncio.ensure_future(tenants.run(gate.wait, group="tenant-b")) for _ in range(3)]
        await settle()
        await clock.advance(5.0)  # both queued jobs of tenant-b time out
        jobs.append(asyncio.ensure_future(tenants.run(gate.wait, group="tenant-b")))
        await settle()
        async with LimitfulCollector([tenants], clock=clock) as collector:
            values = samples(collector)
            text = exposition(collector)
            gate.set()
        await asyncio.gather(*jobs, return_exceptions=True)

    assert values == {
        ("limitful_in_flight", "tenants"): 2,
        ("limitful_queued", "tenants"): 2,
        ("limitful_waiting", "tenants"): 0,
        ("limitful_jobs_total", "tenants", "succeeded"): 1,
        ("limitful_jobs_total", "tenants", "failed"): 0,
        ("limitful_jobs_total", "tenants", "rejected"): 1,
        ("limitful_jobs_total", "tenants", "cancelled"): 0,
        ("limitful_jobs_total", "tenants", "timed-out"): 2,
        ("limitful_snapshot_age_seconds", "tenants"): 0.0,
    }
    assert "tenant-a" not in text and "tenant-b" not in text


async def test_group_names_never_become_labels(clock: ManualClock) -> None:
    @dataclass(frozen=True)
    class Grouped:  # the shape of the grouped snapshot
        groups: dict[str, object]
        in_flight: int
        global_concurrency: int | None

    async with RateController(1, name="inner", clock=clock) as inner:
        snapshot = Grouped({"tenant-42": inner.snapshot()}, 4, 8)
    async with LimitfulCollector([FakeTarget("tenants", snapshot)], clock=clock) as collector:
        text = exposition(collector)

    assert 'limitful_in_flight{name="tenants"} 4.0' in text
    assert "tenant-42" not in text


async def test_every_utility_that_exists_can_be_a_target(clock: ManualClock) -> None:
    async def batch(items: Sequence[int]) -> list[int]:
        return list(items)

    async def read() -> str:
        return "a-secret-reading"

    async def send() -> None:
        return None

    async with (
        RateController(1, name="rate", clock=clock) as rate,
        AsyncAccumulator(
            batch, max_batch_size=2, accumulation_interval=1.0, name="rows", clock=clock
        ) as rows,
        Probe(read, every=60.0, name="probe", clock=clock) as probe,
        DeferredRetryQueue(send, policy=RetryPolicy(clock=clock), name="later") as later,
        InMemorySynchronization(clock=clock) as shared,
    ):
        await settle()
        targets = [rate, rows, probe, later, shared]
        async with LimitfulCollector([rate, rows, probe, later, shared], clock=clock) as collector:
            text = exposition(collector)
            names = {key[1] for key in samples(collector)}

    assert names == {target.name for target in targets}
    # A probe's snapshot holds the user's own value; only numbers are exported.
    assert "a-secret-reading" not in text


async def test_every_family_has_a_help_text_and_the_documented_type(clock: ManualClock) -> None:
    async with (
        RateController(1, name="a", clock=clock) as controller,
        LimitfulCollector([controller], clock=clock) as collector,
    ):
        families = list(collector.collect())

    assert {f.name: f.type for f in families} == {
        "limitful_in_flight": "gauge",
        "limitful_queued": "gauge",
        "limitful_waiting": "gauge",
        "limitful_effective_limit": "gauge",
        "limitful_jobs": "counter",
        "limitful_snapshot_age_seconds": "gauge",
    }
    assert all(family.documentation for family in families)


def test_the_metric_names_are_announced_before_anything_is_copied() -> None:
    collector = LimitfulCollector([FakeTarget("a")])

    described = list(collector.describe())

    assert [family.samples for family in described] == [[]] * len(_METRICS)
    assert {f.name for f in described} == {m.removesuffix("_total") for m in _METRICS}


def test_one_registry_takes_one_collector() -> None:
    # Two would expose each family twice, which is not a valid exposition.
    registry = CollectorRegistry()
    registry.register(LimitfulCollector([FakeTarget("a")]))

    with pytest.raises(ValueError, match="limitful_"):
        registry.register(LimitfulCollector([FakeTarget("b")]))


# -- lifecycle ----------------------------------------------------------------------


async def test_nothing_happens_before_the_collector_is_entered(clock: ManualClock) -> None:
    target = FakeTarget("a")
    tasks = asyncio.all_tasks()

    collector = LimitfulCollector([target], clock=clock)
    await clock.advance(60.0)

    assert list(collector.collect()) == []
    assert target.threads == []
    assert clock.pending_timers == 0
    assert asyncio.all_tasks() == tasks


async def test_entering_copies_at_once_and_leaving_stops_the_timer(clock: ManualClock) -> None:
    target = FakeTarget("a")
    tasks = asyncio.all_tasks()

    async with LimitfulCollector([target], clock=clock) as collector:
        assert len(target.threads) == 1
        await settle()
        assert clock.pending_timers == 1

    assert clock.pending_timers == 0
    assert asyncio.all_tasks() == tasks
    await clock.advance(60.0)
    assert len(target.threads) == 1
    assert samples(collector)["limitful_snapshot_age_seconds", "a"] == 60.0


async def test_entering_twice_starts_one_timer(clock: ManualClock) -> None:
    target = FakeTarget("a")
    collector = LimitfulCollector([target], clock=clock)

    async with collector:
        async with collector:
            await settle()
            assert clock.pending_timers == 1
            assert len(target.threads) == 1
        # Leaving any block closes the resource, as for every Limitful resource.
        assert clock.pending_timers == 0


async def test_cancelling_the_task_that_entered_stops_the_timer(clock: ManualClock) -> None:
    entered = asyncio.Event()

    async def serve() -> None:
        async with LimitfulCollector([FakeTarget("a")], clock=clock):
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(serve())
    await entered.wait()
    await settle()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert clock.pending_timers == 0
    assert asyncio.all_tasks() == {asyncio.current_task()}


async def test_a_task_cancelled_before_it_enters_leaves_nothing_behind(
    clock: ManualClock,
) -> None:
    async def serve() -> None:
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        async with LimitfulCollector([FakeTarget("a")], clock=clock):
            await asyncio.sleep(0)

    with pytest.raises(asyncio.CancelledError):
        await asyncio.create_task(serve())
    await settle()
    assert clock.pending_timers == 0
    assert asyncio.all_tasks() == {asyncio.current_task()}


async def test_closing_without_entering_is_allowed_and_final(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    collector = LimitfulCollector([FakeTarget("a")], clock=clock)
    collector.subscribe(recorder)

    await collector.aclose()
    await collector.aclose(mode="cancel-pending")

    assert [e.current for e in recorder.of_type(StateChanged)] == ["draining", "closed"]
    assert list(collector.collect()) == []


async def test_a_target_that_raises_is_reported_and_the_others_are_still_copied(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    broken = FakeTarget("broken")
    broken.error = RuntimeError("no snapshot today")
    healthy = FakeTarget("healthy")

    async with LimitfulCollector([broken, healthy], every=1.0, clock=clock) as collector:
        first = samples(collector)
        await clock.advance(1.0)

    assert {key[1] for key in first} == {"healthy"}
    assert len(healthy.threads) == 2
    assert [context["exception"] for context in loop_errors] == [broken.error] * 2
    assert "'broken'" in loop_errors[0]["message"]


async def test_a_target_that_starts_to_raise_keeps_its_last_copy_and_ages(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    target = FakeTarget("a")
    async with LimitfulCollector([target], every=1.0, clock=clock) as collector:
        target.error = RuntimeError("gone")
        await clock.advance(3.0)
        stale = samples(collector)
        target.error = None
        await clock.advance(1.0)
        fresh = samples(collector)

    assert stale["limitful_in_flight", "a"] == 1
    assert stale["limitful_snapshot_age_seconds", "a"] == 3.0
    assert fresh["limitful_snapshot_age_seconds", "a"] == 0.0
    assert len(loop_errors) == 3


async def test_a_closed_target_is_still_copied(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    controller = RateController(3, name="done", clock=clock)
    async with LimitfulCollector([controller], every=1.0, clock=clock) as collector:
        await controller.aclose()
        await clock.advance(1.0)
        values = samples(collector)

    assert values["limitful_in_flight", "done"] == 0
    assert values["limitful_snapshot_age_seconds", "done"] == 0.0
    assert loop_errors == []


async def test_a_clock_that_breaks_stops_the_refresh_and_says_so(
    loop_errors: list[dict[str, Any]],
) -> None:
    class Broken(ManualClock):
        async def sleep_until(self, deadline: float, /) -> None:
            raise OSError("no timer")

    async with LimitfulCollector([FakeTarget("a")], clock=Broken()) as collector:
        await settle()
        assert samples(collector)["limitful_in_flight", "a"] == 1

    assert [type(context["exception"]) for context in loop_errors] == [OSError]
