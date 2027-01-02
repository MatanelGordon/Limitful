"""Negative controls: every line ending in the expect-error marker must fail strict Pyright.

The documentation says a caller *cannot* write these. A stub that merely
accepts every published example could still be too permissive, so `check.py`
type-checks this file on its own and compares the lines Pyright rejects with
the marked lines: a marked line Pyright accepts means the stub (or the docs)
allow something the docs forbid; an unmarked line Pyright rejects means a
control is wrong. Nothing here runs.
"""

import asyncio
from collections.abc import Sequence

import httpx

import limitful
from limitful import (
    AdaptiveSample,
    AsyncAccumulator,
    CapacityProposal,
    DefaultOverclockPolicy,
    DeferredRetryQueue,
    DynamicGroupController,
    Err,
    Group,
    GroupConfig,
    GroupedRateController,
    Keep,
    Probe,
    RateController,
    RateJobOptions,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    Wait,
    WeightedAsyncAccumulator,
    adaptive_policy,
    capture,
)


async def fetch(http: httpx.AsyncClient, user_id: str) -> int:
    return (await http.get(f"/users/{user_id}")).status_code


def parse(raw: str) -> int:  # synchronous: not a submittable job
    return int(raw)


async def length(text: str) -> int:
    await asyncio.sleep(0)
    return len(text)


def keep(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    return None, Keep("steady")


def key_of(text: str) -> str:
    """A key or group function with the wrapped function's own parameters."""
    return text


class CompletePolicy:
    """Every member of the policy protocol; the two below each miss one."""

    nominal: int | None = None
    evaluate_every = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        return ()

    def initial_state(self) -> None:
        return None

    def __call__(self, state: None, sample: AdaptiveSample, /) -> tuple[None, CapacityProposal]:
        return None, Keep("steady")


class PolicyWithoutNominal:
    evaluate_every = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        return ()

    def initial_state(self) -> None:
        return None

    def __call__(self, state: None, sample: AdaptiveSample, /) -> tuple[None, CapacityProposal]:
        return None, Keep("steady")


class PolicyWithoutCheck:
    nominal: int | None = None
    evaluate_every = 1.0

    def initial_state(self) -> None:
        return None

    def __call__(self, state: None, sample: AdaptiveSample, /) -> tuple[None, CapacityProposal]:
        return None, Keep("steady")


async def batch(items: Sequence[str]) -> list[int | Exception]:
    return [len(item) for item in items]


def configure(tenant: str) -> GroupConfig:
    return GroupConfig.rate(4, max_queued=10)


async def controls(http: httpx.AsyncClient) -> None:
    rate = RateController(8, max_queued=100)
    throughput = ThroughputController(10, 1.0, strategy=SlidingWindow(), max_queued=100)
    grouped = GroupedRateController(groups={"a": Group(concurrency=1, max_queued=1)})
    dynamic = DynamicGroupController(
        configure_group=configure, idle_time_to_live=60.0, max_active_groups=10
    )
    skus = ["a", "b"]

    # Construction (controller pages § Options and defaults): every queue is bounded,
    # by default to 1024 (D-240), so leaving `max_queued` out is accepted everywhere
    # except on a dynamic group's child, which states its own bound (D-246). The
    # throughput strategy is explicit, dynamic TTL and cap are mandatory, GroupConfig
    # is built only by `.rate(...)` or `.throughput(...)`, each with only its own
    # keywords (throughput needs `per` and `strategy`), `over_max` has no default,
    # accumulator batch bounds have none either, and choices with parameters are
    # keyword-only frozen values.
    RateController(8)
    Group(concurrency=1)
    GroupConfig.rate(5)  # expect-error
    GroupConfig.throughput(5, 1.0, strategy=SlidingWindow())  # expect-error
    ThroughputController(10, 1.0, max_queued=100)  # expect-error
    DynamicGroupController(configure_group=configure, max_active_groups=10)  # expect-error
    GroupConfig(5, max_queued=5)  # expect-error
    GroupConfig.rate(5, per=1.0, max_queued=5)  # expect-error
    GroupConfig.rate(5, strategy=SlidingWindow(), max_queued=5)  # expect-error
    GroupConfig.throughput(5, 1.0, max_queued=5)  # expect-error
    GroupConfig.throughput(5, max_queued=5, strategy=SlidingWindow())  # expect-error
    Wait(500)  # expect-error
    WeightedAsyncAccumulator(batch, weight=len, max_batch_weight=10, accumulation_interval=0.1, max_queued=10)  # expect-error
    AsyncAccumulator(batch, accumulation_interval=0.1)  # expect-error
    AsyncAccumulator(batch, max_batch_size=10)  # expect-error

    # Retry (D-249): every argument has a default; a fixed delay and a backoff
    # function together are still a configuration error.
    limitful.retry()
    limitful.retry(attempts=5)
    limitful.retry(delay=0.1)
    limitful.retry(backoff=lambda context: 0.1)
    limitful.RetryPolicy(attempts=2, delay=0.1)
    limitful.retry(attempts=3, delay=0.1, backoff=lambda context: 0.1)  # expect-error

    # Graceful shutdown (D-248): set on a controller at construction, never per call,
    # per group, or on a resource that keeps its own shutdown.
    RateController(8, graceful_shutdown_period=30.0)
    ThroughputController(10, 1.0, strategy=SlidingWindow(), graceful_shutdown_period=30.0)
    GroupedRateController(groups={"a": Group(concurrency=1)}, graceful_shutdown_period=30.0)
    DynamicGroupController(configure_group=configure, idle_time_to_live=1.0, max_active_groups=1, graceful_shutdown_period=30.0)
    Group(concurrency=1, graceful_shutdown_period=1.0)  # expect-error
    GroupConfig.rate(5, max_queued=5, graceful_shutdown_period=1.0)  # expect-error
    AsyncAccumulator(batch, max_batch_size=10, accumulation_interval=0.1, graceful_shutdown_period=1.0)  # expect-error
    DeferredRetryQueue(length, policy=limitful.retry(), graceful_shutdown_period=1.0)  # expect-error
    Probe(length_of_queue, every=1.0, graceful_shutdown_period=1.0)  # expect-error
    await rate.run(length, "a", graceful_shutdown_period=1.0)  # expect-error
    await rate.aclose(graceful_shutdown_period=1.0)  # expect-error

    # Call coalescing (D-244, D-251): a wrapper option, exclusive with deduplication;
    # a wrapped call takes no job options.
    shared = rate.wrap(length, share_job_by=key_of)
    await shared("a")
    await shared("a", deadline=1.0)  # expect-error
    _ = rate.wrap(length, deduplicate_by=key_of)
    _ = grouped.wrap(length, group_by=key_of, deduplicate_by=key_of)
    _ = grouped.wrap(length, group_by=key_of, share_job_by=key_of)
    _ = rate.wrap(length, deduplicate_by=key_of, share_job_by=key_of)  # expect-error
    _ = grouped.wrap(length, group_by=key_of, deduplicate_by=key_of, share_job_by=key_of)  # expect-error
    _ = rate.wrap(share_job_by=key_of)  # expect-error
    await rate.run(length, "a", share_job_by=key_of)  # expect-error

    # Adaptive capacity (D-266): the controller's number is the ceiling, so a policy
    # states only the nominal value.
    DefaultOverclockPolicy(nominal=2, enter_after=1.0, exit_after=1.0, max_duration=1.0, cooldown=1.0)
    DefaultOverclockPolicy(enter_after=1.0, exit_after=1.0, max_duration=1.0, cooldown=1.0)  # expect-error
    DefaultOverclockPolicy(nominal=2, maximum=4, enter_after=1.0, exit_after=1.0, max_duration=1.0, cooldown=1.0)  # expect-error
    adaptive_policy(keep, initial=None, nominal=4)
    adaptive_policy(keep, initial=None, maximum=4)  # expect-error
    RateController(8, adaptive=CompletePolicy())
    RateController(8, adaptive=PolicyWithoutNominal())  # expect-error
    RateController(8, adaptive=PolicyWithoutCheck())  # expect-error

    # The same two rules where they are easy to lose: a weighted accumulator has
    # no shutdown period, and a dynamic group's wrapper has one duplicate policy.
    WeightedAsyncAccumulator(batch, weight=len, max_batch_weight=10, over_max="reject", accumulation_interval=0.1)
    WeightedAsyncAccumulator(batch, weight=len, max_batch_weight=10, over_max="reject", accumulation_interval=0.1, graceful_shutdown_period=1.0)  # expect-error
    dynamic = DynamicGroupController(configure_group=configure, idle_time_to_live=1.0, max_active_groups=1)
    _ = dynamic.wrap(length, group_by=key_of, share_job_by=key_of)
    _ = dynamic.wrap(length, group_by=key_of, deduplicate_by=key_of, share_job_by=key_of)  # expect-error

    # Submission (controller.md § run): a function plus positional arguments; the
    # keywords are Limitful's. No coroutine objects, no job kwargs, no sync functions,
    # no `cost` on a rate controller, and a grouped controller always names a group.
    await rate.run(fetch(http, "u-1"))  # expect-error
    await rate.run(fetch, http, "u-1", cost=2)  # expect-error
    await rate.run(fetch, http, "u-1", expand=True)  # expect-error
    await rate.run(fetch, http)  # expect-error
    await rate.run(parse, "1")  # expect-error
    await grouped.run(fetch, http, "u-1")  # expect-error
    await grouped.run(fetch, http, "u-1", group="a", cost=2)  # expect-error
    await dynamic.run(fetch, http, "u-1")  # expect-error
    interactive: RateJobOptions = {"priority": 1, "cost": 2}  # expect-error
    await rate.run(fetch, http, "u-2", **interactive)

    # Fan-out (controller.md § Fan-out with map): throughput needs `max_pending`;
    # grouped controllers have no `map` at all.
    async with throughput.map(length, skus):  # expect-error
        pass
    _ = grouped.map  # expect-error

    # The decorator-factory form of `wrap` takes `name=` only (PY-002 § Consequences).
    _ = rate.wrap(deduplicate_by=parse)  # expect-error

    # Retry inside a controller is the usually-wrong order, but it is accepted, as in
    # every binding (D-261): composition order is the caller's decision.
    _ = rate.wrap(limitful.retry(attempts=2, delay=0.1)(length))

    # Borrowed gates (controller.md § The shared surface as a type): a grouped
    # controller is not a `Controller`, because its `run` requires `group=`.
    AsyncAccumulator(batch, max_batch_size=10, accumulation_interval=0.1, max_queued=10, controller=grouped)  # expect-error

    # Literals: shutdown modes and timeout stages are closed sets.
    await rate.aclose(mode="cancel")  # expect-error
    _ = TimedOutError(stage="queued")  # expect-error

    # Outcomes (controller.md § Values on request): `Err.error` is a LimitfulError and
    # `capture` takes an awaitable, not a function.
    _ = Err(error=ValueError("x"))  # expect-error
    _ = await capture(parse)  # expect-error

    # Absence types are honest: `None` must be handled before use.
    estimate = rate.estimated_start_at()
    _ = estimate.starts_in  # expect-error
    async with Probe(length_of_queue, every=1.0) as probe:
        _ = probe.current().value  # expect-error


async def length_of_queue() -> int:
    await asyncio.sleep(0)
    return 0


def bridge_controls(http: httpx.AsyncClient) -> None:
    """sync.md § The bridge: a lifespan factory in; functions plus positional arguments only."""
    from collections.abc import AsyncGenerator
    from contextlib import asynccontextmanager

    from limitful.sync import LoopThread

    @asynccontextmanager
    async def lifespan() -> AsyncGenerator[RateController]:
        async with RateController(2, max_queued=10) as limit:
            yield limit

    bridge = LoopThread(lifespan)
    limit = bridge.resources
    _ = bridge.call(limit.run, fetch, http, "u-1", timeout=5.0)
    LoopThread(limit)  # expect-error
    bridge.call(fetch(http, "u-1"))  # expect-error
    bridge.call(parse, "1")  # expect-error
    bridge.call(fetch, http, "u-1", priority=1)  # expect-error
