"""Weight-budgeted batches.

WAA-008 and WAA-016 are covered by the `test_accumulator_*` files, which run
their cases against this class with a constant weight of 1 too.
"""

import asyncio
import random
from collections.abc import Sequence
from typing import Any, Literal

import pytest
from _accumulator_helpers import Batch, failure_of, start

from limitful import (
    BatchStarted,
    InvalidJobOptionsError,
    ItemCarriedOver,
    JobRejected,
    LimitfulEvent,
    OverweightItemError,
    TimedOutError,
    WeightedAsyncAccumulator,
)
from limitful.testing import EventRecorder, ManualClock, settle


class Weigh:
    """The weight of "name:7" is 7, and every call is recorded."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def __call__(self, item: str) -> int:
        self.calls.append(item)
        return weight_of(item)


def weight_of(item: str) -> int:
    return int(item.partition(":")[2])


def weighted(
    batch: Batch,
    clock: ManualClock,
    *,
    budget: int = 10,
    over_max: Literal["reject", "run-alone"] = "reject",
    **options: Any,
) -> WeightedAsyncAccumulator[str, str]:
    options.setdefault("weight", weight_of)
    return WeightedAsyncAccumulator(
        batch,
        max_batch_weight=budget,
        over_max=over_max,
        accumulation_interval=1.0,
        clock=clock,
        **options,
    )


def totals(batch: Batch) -> list[int]:
    return [sum(weight_of(item) for item in call) for call in batch.calls]


# WAA-001, WAA-002: the weight is computed once, at submission, and never during assembly
async def test_the_weight_is_computed_once_at_submit(clock: ManualClock) -> None:
    weigh, batch = Weigh(), Batch(gated=True)
    async with weighted(batch, clock, weight=weigh) as acc:
        await start(acc, "a:4")
        assert weigh.calls == ["a:4"]
        tasks = await start(acc, "b:4", "c:4", "d:4")
        acc.snapshot()
        assert weigh.calls == ["a:4", "b:4", "c:4", "d:4"]
        await batch.open()
        await clock.advance(1.0)
        assert all(task.done() for task in tasks)
    assert weigh.calls == ["a:4", "b:4", "c:4", "d:4"]
    assert totals(batch) == [8, 8]


# WAA-003, WAA-004: an item that would overshoot waits for the next batch, whole
async def test_an_item_that_does_not_fit_is_carried_over(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with weighted(batch, clock) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a:6", "b:6")

        assert batch.calls == [["a:6"]]  # closed because b would not fit
        await clock.advance(0.999)
        assert len(batch.calls) == 1  # b opened a window of its own
        await clock.advance(0.001)
        assert batch.calls == [["a:6"], ["b:6"]]
        assert [task.result() for task in tasks] == ["A:6", "B:6"]

    (carried,) = recorder.of_type(ItemCarriedOver)
    assert (carried.weight, carried.batch_weight) == (6, 6)
    started = recorder.of_type(BatchStarted)
    assert [(event.size, event.weight, event.reason) for event in started] == [
        (1, 6, "weight"),
        (1, 6, "interval"),
    ]


# WAA-003: a batch that reaches the budget exactly closes at once
async def test_the_exact_budget_closes_the_batch(clock: ManualClock) -> None:
    batch = Batch()
    async with weighted(batch, clock) as acc:
        await start(acc, "a:7", "b:3")
        assert batch.calls == [["a:7", "b:3"]]
        assert clock.pending_timers == 0


# WAA-003, WAA-004: over random weights nothing overshoots, splits, drops or reorders
@pytest.mark.parametrize("seed", range(8))
async def test_random_weights_stay_inside_the_budget(clock: ManualClock, seed: int) -> None:
    rng = random.Random(seed)
    items = [f"i{n}:{rng.randint(1, 13)}" for n in range(60)]
    batch = Batch(gated=True)
    async with weighted(
        batch, clock, over_max="run-alone", max_batch_size=4, max_concurrent_batches=2
    ) as acc:
        tasks: list[asyncio.Task[str]] = []
        for item in items:
            tasks += await start(acc, item)
            if batch.running and rng.random() < 0.4:
                await batch.release()
            if rng.random() < 0.2:
                await clock.advance(1.0)
        await batch.open()
        await clock.advance(1.0)
        assert all(task.done() for task in tasks)

    assert [item for call in batch.calls for item in call] == items
    for call, total in zip(batch.calls, totals(batch), strict=True):
        assert len(call) <= 4
        assert total <= 10 or len(call) == 1
    assert batch.peak <= 2


# WAA-005: strict mode rejects an over-max item at submission
async def test_reject_mode_refuses_an_overweight_item(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with weighted(batch, clock, name="w") as acc:
        acc.subscribe(recorder)
        with pytest.raises(OverweightItemError) as raised:
            await acc.submit("big:11", id="big")
        assert (raised.value.weight, raised.value.max_batch_weight) == (11, 10)
        assert raised.value.source == "w"
        assert acc.snapshot().queued == 0
        assert clock.pending_timers == 0
    assert [(event.job_id, event.reason) for event in recorder.of_type(JobRejected)] == [
        ("big", "overweight")
    ]
    assert batch.calls == []


# WAA-006, WAA-007: run-alone gives an over-max item a batch of its own, at once
async def test_run_alone_runs_the_item_by_itself(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with weighted(batch, clock, over_max="run-alone") as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "big:25")
        assert batch.calls == [["big:25"]]
        assert tasks[0].result() == "BIG:25"
    (started,) = recorder.of_type(BatchStarted)
    assert (started.size, started.weight, started.reason) == (1, 25, "weight")


# WAA-006, WAA-007: it neither joins the batch before it nor lets the next item join
@pytest.mark.parametrize("busy", [False, True])
async def test_an_overweight_item_is_never_batched_with_others(
    clock: ManualClock, busy: bool
) -> None:
    batch = Batch(gated=busy)
    async with weighted(batch, clock, over_max="run-alone") as acc:
        if busy:
            await start(acc, "first:10")
        tasks = await start(acc, "a:2", "big:25", "b:2")
        await batch.open()
        await clock.advance(1.0)
        assert all(task.done() for task in tasks)

    assert batch.calls[-3:] == [["a:2"], ["big:25"], ["b:2"]]


# WAA-009: two slots and re-entrant work never claim one item twice
async def test_contending_batch_slots_claim_each_item_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with weighted(batch, clock, max_concurrent_batches=2, max_queued=100) as acc:
        extra: list[asyncio.Task[str]] = []
        victims: list[asyncio.Task[str]] = []

        def interfere(event: LimitfulEvent) -> None:
            # Runs between one claim and the next: submit and cancel from inside it.
            if isinstance(event, ItemCarriedOver) and len(extra) < 3:
                extra.append(asyncio.create_task(acc.submit(f"extra{len(extra)}:5")))
                if victims:
                    victims.pop().cancel()

        acc.subscribe(interfere)
        acc.subscribe(recorder)
        tasks = await start(acc, *[f"i{n}:{3 + n % 5}" for n in range(12)])
        victims.append(tasks[-1])
        while batch.running:
            await batch.release()
            if not batch.running:
                await clock.advance(1.0)
        await clock.advance(1.0)

        claimed = [item for call in batch.calls for item in call]
        assert len(claimed) == len(set(claimed))
        assert [event.weight for event in recorder.of_type(BatchStarted)] == totals(batch)
        assert max(totals(batch)) <= 10
        cancelled = [task for task in tasks if task.cancelled()]
        assert len(claimed) == len(tasks) + len(extra) - len(cancelled)
        assert (len(extra), len(cancelled)) == (3, 1)
        assert acc.snapshot().queued_weight == 0


# WAA-009: a batch function that submits while it runs sees a consistent queue
async def test_submitting_from_inside_the_batch_function(clock: ManualClock) -> None:
    spawned: list[asyncio.Task[str]] = []
    calls: list[list[str]] = []
    acc: WeightedAsyncAccumulator[str, str]

    async def recursive(items: Sequence[str]) -> list[str | Exception]:
        calls.append(list(items))
        if len(calls) == 1:
            spawned.append(asyncio.create_task(acc.submit("child:10")))
        return list(items)

    acc = WeightedAsyncAccumulator(
        recursive,
        weight=weight_of,
        max_batch_weight=10,
        over_max="reject",
        accumulation_interval=1.0,
        clock=clock,
    )
    async with acc:
        assert await acc.submit("parent:10") == "parent:10"
        await settle()
    assert calls == [["parent:10"], ["child:10"]]
    assert spawned[0].result() == "child:10"


# WAA-010: a carried-over item keeps its queue-wait deadline
async def test_a_carried_item_keeps_its_queue_wait_deadline(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with weighted(batch, clock, queue_wait_timeout=2.0) as acc:
        acc.subscribe(recorder)
        await start(acc, "first:10")
        queued = await start(acc, "a:6")
        await clock.advance(1.5)
        carried = await start(acc, "b:6")
        await batch.release()  # a runs; b is carried over
        assert batch.calls[-1] == ["a:6"]
        assert len(recorder.of_type(ItemCarriedOver)) == 1
        await clock.advance(1.999)
        assert not carried[0].done()
        await clock.advance(0.001)
        error = await failure_of(carried[0])
        assert isinstance(error, TimedOutError)
        assert error.stage == "queue-wait"
        await batch.open()
        assert queued[0].result() == "A:6"
    assert ["b:6"] not in batch.calls
    assert clock.pending_timers == 0


# WAA-010: cancelling a carried-over item removes it for good
async def test_a_carried_item_can_be_cancelled(clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with weighted(batch, clock) as acc:
        await start(acc, "first:10")
        tasks = await start(acc, "a:6", "b:6", "c:3")
        await batch.release()
        assert batch.calls[-1] == ["a:6"]
        assert acc.snapshot().queued_weight == 9

        tasks[1].cancel()
        await settle()
        assert acc.snapshot().queued_weight == 3
        await batch.open()
        await clock.advance(1.0)
    assert batch.calls == [["first:10"], ["a:6"], ["c:3"]]


# WAA-011: snapshots report queued weight beside the queued count
async def test_snapshot_weight(clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with weighted(batch, clock) as acc:
        assert acc.snapshot().queued_weight == 0
        await start(acc, "first:10", "a:6", "b:7", "c:2")
        snapshot = acc.snapshot()
        assert (snapshot.queued, snapshot.queued_weight) == (3, 15)
        assert snapshot.current_batch_size == 1
        await batch.open()
        await clock.advance(1.0)
    assert acc.snapshot().queued_weight == 0


# WAA-012: drain runs carried-over items as further batches
async def test_drain_runs_carried_items(clock: ManualClock) -> None:
    batch = Batch()
    async with weighted(batch, clock, over_max="run-alone") as acc:
        tasks = await start(acc, "a:6", "b:6", "c:25", "d:6")
    assert batch.calls == [["a:6"], ["b:6"], ["c:25"], ["d:6"]]
    assert all(task.done() for task in tasks)
    assert clock.now() == 0.0


# Both bounds apply, and the one reached first closes the batch.
async def test_the_size_bound_closes_a_light_batch(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with weighted(batch, clock, max_batch_size=2) as acc:
        acc.subscribe(recorder)
        await start(acc, "a:1", "b:1")
        await start(acc, "c:5", "d:1")
    assert [event.reason for event in recorder.of_type(BatchStarted)] == ["size", "size"]
    assert recorder.of_type(ItemCarriedOver) == []


@pytest.mark.parametrize("bad", [0, -1, 1.5, "3", None, True])
async def test_an_invalid_weight_is_refused_at_submit(clock: ManualClock, bad: Any) -> None:
    batch = Batch()
    async with weighted(batch, clock, weight=lambda _item: bad, name="w") as acc:
        with pytest.raises(InvalidJobOptionsError) as raised:
            await acc.submit("a:1")
        assert "weight" in raised.value.reason
        assert raised.value.source == "w"
        assert acc.snapshot().queued == 0
    assert batch.calls == []


async def test_a_raising_weight_function_propagates_unchanged(clock: ManualClock) -> None:
    boom = LookupError("no tokenizer")

    def weigh(_item: str) -> int:
        raise boom

    async with weighted(Batch(), clock, weight=weigh) as acc:
        with pytest.raises(LookupError) as raised:
            await acc.submit("a:1")
        assert raised.value is boom
        assert acc.snapshot().totals.accepted == 0


async def test_a_submission_after_close_is_not_weighed(clock: ManualClock) -> None:
    from limitful import ControllerClosedError

    weigh = Weigh()
    acc = weighted(Batch(), clock, weight=weigh)
    await acc.aclose()
    with pytest.raises(ControllerClosedError):
        await acc.submit("a:1")
    assert weigh.calls == []


async def test_keyed_and_weighted_together(clock: ManualClock) -> None:
    batch = Batch(lambda items: {item.partition(":")[0]: item for item in reversed(items)})
    async with weighted(batch, clock, key=lambda item: item.partition(":")[0]) as acc:
        assert list(await asyncio.gather(acc.submit("a:5"), acc.submit("b:5"))) == ["a:5", "b:5"]
