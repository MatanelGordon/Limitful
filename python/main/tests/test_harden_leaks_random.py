"""Random churn on one controller, then: idle it keeps no job, closed it leaves nothing.

Submissions of every shape, cancellations at random points, deadlines, timeouts,
failures, overflow, queue queries, limit changes and listeners coming and going.
While the controller is still open but idle, no task, timer or job argument may be
left; after it is closed, the controller itself must be collectable.

Replay one seed with `LIMITFUL_HARDEN_SEED=<n>`; widen a sweep with
`LIMITFUL_HARDEN_SEEDS=<count>`.
"""

import asyncio
import random
import weakref
from collections.abc import Callable
from typing import Any

import pytest
from _harden_core_helpers import chaos_classify, chaos_policy, pick_overflow, seeds
from _harden_leaks_helpers import Payload, alive, assert_quiet

from limitful import (
    DynamicGroupController,
    FixedWindow,
    Group,
    GroupConfig,
    GroupedRateController,
    InMemorySynchronization,
    LimitfulError,
    LimitfulWarning,
    RateController,
    SlidingWindow,
    Strategy,
    ThroughputController,
    TokenBucket,
)
from limitful.testing import ManualClock, settle

OPERATIONS = 60


def _timeouts(rng: random.Random) -> "dict[str, Any]":
    return {
        "max_queued": rng.randint(1, 6),
        "overflow": pick_overflow(rng),
        "pre_admission_timeout": rng.choice([None, 1.0, 4.0]),
        "queue_wait_timeout": rng.choice([None, 2.0, 9.0]),
        "execution_timeout": rng.choice([None, 1.5, 5.0]),
    }


def _adaptive(rng: random.Random) -> "dict[str, Any]":
    if rng.random() < 0.6:
        return {}
    return {"adaptive": chaos_policy(rng), "classify": chaos_classify(rng)}


def _controller(
    rng: random.Random, clock: ManualClock
) -> "tuple[str, Any, Callable[[], dict[str, Any]]]":
    """A random controller and what one submission to it needs."""
    kind = rng.choice(["rate", "shared", "throughput", "grouped", "dynamic"])
    nothing: Callable[[], dict[str, Any]] = dict
    if kind == "rate":
        options = {**_timeouts(rng), **_adaptive(rng)}
        return kind, RateController(rng.randint(1, 3), clock=clock, **options), nothing
    if kind == "shared":
        provider = InMemorySynchronization(clock=clock)
        shared = RateController(
            rng.randint(1, 3),
            synchronization=provider.scope("s"),
            clock=clock,
            **_timeouts(rng),
        )
        return kind, shared, nothing
    if kind == "throughput":
        strategies: list[Strategy] = [FixedWindow(), SlidingWindow(), TokenBucket(capacity=3)]
        strategy = rng.choice(strategies)
        options = {**_timeouts(rng), **_adaptive(rng)}
        limiter = ThroughputController(
            rng.randint(1, 3),
            rng.choice([0.5, 2.0]),
            strategy=strategy,
            smooth=rng.random() < 0.2,
            clock=clock,
            **options,
        )
        return kind, limiter, nothing
    if kind == "grouped":
        grouped = GroupedRateController(
            groups={
                "a": Group(concurrency=1, **_timeouts(rng)),
                "b": Group(concurrency=2, **_timeouts(rng)),
            },
            global_concurrency=rng.choice([None, 1, 2]),
            clock=clock,
        )
        return kind, grouped, lambda: {"group": rng.choice(["a", "b", "b", "missing"])}

    def configure(key: str) -> GroupConfig:
        # The same settings every time a key is seen, whatever order keys arrive in.
        own = random.Random(key)
        if own.random() < 0.5:
            return GroupConfig.rate(own.randint(1, 2), **_timeouts(own))
        return GroupConfig.throughput(
            own.randint(1, 2), 2, strategy=SlidingWindow(), **_timeouts(own)
        )

    dynamic = DynamicGroupController(
        configure_group=configure,
        idle_time_to_live=rng.choice([0.5, 3.0]),
        max_active_groups=rng.randint(2, 6),
        global_concurrency=rng.choice([None, 2]),
        clock=clock,
    )
    return kind, dynamic, lambda: {"group": f"k{rng.randrange(12)}"}


async def _one_run(seed: int) -> "tuple[str, ManualClock, weakref.ref[object]]":
    """One controller's life; returns what is needed to see that it is gone."""
    rng = random.Random(seed)
    clock = ManualClock()
    kind, controller, where = _controller(rng, clock)
    gates: list[asyncio.Event] = []
    calls: list[asyncio.Task[Any]] = []
    listeners: list[Callable[[], None]] = []
    arguments: list[weakref.ref[object]] = []
    finished = False

    async def job(payload: Payload, gate: asyncio.Event, fail: bool) -> Payload:
        if not finished:
            await gate.wait()
        if fail:
            raise ValueError("job failed")
        return payload

    def payload() -> Payload:
        item = Payload()
        arguments.append(weakref.ref(item))
        return item

    def gate() -> asyncio.Event:
        event = asyncio.Event()
        if rng.random() < 0.3:
            event.set()
        gates.append(event)
        return event

    async def through_slot(item: Payload, event: asyncio.Event, options: "dict[str, Any]") -> None:
        async with controller.slot(**options):
            await job(item, event, rng.random() < 0.2)

    async def through_map(items: "list[Payload]") -> None:
        event = gate()

        async def one(item: Payload) -> Payload:
            return await job(item, event, False)

        async with controller.map(
            one, items, capture=rng.random() < 0.5, max_pending=rng.randint(1, 4)
        ) as results:
            async for _ in results:
                if rng.random() < 0.3:
                    break

    def submit() -> None:
        options = where()
        if rng.random() < 0.3:
            options["priority"] = rng.randint(-1, 1)
        if rng.random() < 0.3:
            options["deadline"] = rng.choice([0.0, 0.5, 3.0, 100.0])
        shape = rng.choice(["run", "run", "run", "slot", "map"])
        if shape == "map" and kind in ("rate", "shared", "throughput"):
            work = through_map([payload() for _ in range(rng.randint(1, 4))])
        elif shape == "slot":
            work = through_slot(payload(), gate(), options)
        else:
            work = controller.run(job, payload(), gate(), rng.random() < 0.2, **options)
        calls.append(asyncio.ensure_future(work))

    for _ in range(OPERATIONS):
        roll = rng.randrange(16)
        if roll < 6:
            submit()
        elif roll == 6 and calls:
            rng.choice(calls).cancel()
        elif roll == 7 and gates:
            rng.choice(gates).set()
        elif roll == 8:
            await clock.advance(rng.choice([0.25, 1.0, 5.0]))
        elif roll == 9:
            listeners.append(controller.subscribe(lambda _: None))
        elif roll == 10 and listeners:
            listeners.pop(rng.randrange(len(listeners)))()
        elif roll == 11:
            controller.snapshot()
        elif roll == 12 and kind in ("rate", "throughput"):
            controller.can_start_now()
        elif roll == 13 and kind == "throughput":
            controller.estimated_start_at()
        elif roll == 14 and kind == "throughput":
            await controller.update(limit=rng.randint(1, 3))
        await settle()

    # Let everything end while the controller stays open.
    finished = True
    for event in gates:
        event.set()
    for _ in range(300):
        await settle()
        if all(call.done() for call in calls):
            break
        await clock.advance(1)
    assert all(call.done() for call in calls), "a call never ended"
    for call in calls:
        if not call.cancelled():
            error = call.exception()
            assert error is None or isinstance(error, (LimitfulError, ValueError, KeyError)), error
            del error  # its traceback holds the job's frames
        del call  # and the task its result
    calls.clear()
    # A last start drops what the throughput gate remembers of the queue (LK-1).
    await clock.advance(1000)
    last = asyncio.create_task(controller.run(job, Payload(), asyncio.Event(), False, **where()))
    for _ in range(50):
        await settle()
        if last.done():
            break
        await clock.advance(1)
    await asyncio.gather(last, return_exceptions=True)
    del last
    await clock.advance(1000)

    await assert_quiet(clock)
    assert alive(arguments) == [], f"an idle {kind} controller keeps job arguments"
    if kind == "dynamic":
        assert controller.snapshot().active_groups == 0
    if kind in ("rate", "shared", "throughput"):
        snapshot = controller.snapshot()
        assert (snapshot.in_flight, snapshot.queued) == (0, 0)

    for unsubscribe in listeners:
        unsubscribe()
    assert len(controller._hub._listeners) == 0
    closing = asyncio.create_task(controller.aclose())
    for _ in range(50):
        await settle()
        if closing.done():
            break
        await clock.advance(1)
    await closing
    return kind, clock, weakref.ref(controller)


@pytest.mark.filterwarnings(f"ignore::{LimitfulWarning.__module__}.LimitfulWarning")
@pytest.mark.parametrize("batch", seeds(50), ids=lambda batch: f"seeds-{batch.start}")
async def test_random_churn_leaves_nothing_behind(
    batch: range, loop_errors: "list[dict[str, Any]]"
) -> None:
    for seed in batch:
        try:
            kind, clock, held = await _one_run(seed)
            await assert_quiet(clock)
            assert alive([held]) == [], f"a closed {kind} controller is still referenced"
            assert loop_errors == []
        except BaseException as error:
            raise AssertionError(f"seed {seed} (LIMITFUL_HARDEN_SEED={seed}): {error!r}") from error
