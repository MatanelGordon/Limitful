"""The sync bridge and the Prometheus collector: threads, tasks and references.

Threads meet at events, as in the other bridge tests. Nothing here sleeps.
"""

import asyncio
import gc
import threading
import weakref
from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import pytest
from _harden_leaks_helpers import TOLERANCE, Payload, alive, assert_quiet, footprint
from _sync_bridge_helpers import WAIT, leaked_threads
from prometheus_client import CollectorRegistry, generate_latest

from limitful import RateController
from limitful.prometheus import LimitfulCollector
from limitful.sync import LoopThread
from limitful.testing import ManualClock, settle


@pytest.fixture(autouse=True)
def no_thread_is_left() -> Iterator[None]:
    yield from leaked_threads()


@dataclass
class Resources:
    limiter: RateController
    forever: asyncio.Event


@asynccontextmanager
async def resources() -> AsyncGenerator[Resources, None]:
    async with RateController(2, max_queued=100) as limiter:
        yield Resources(limiter, asyncio.Event())


async def _echo(payload: Payload) -> Payload:
    return payload


async def _fail(payload: Payload) -> None:
    raise ValueError("no")


async def _stuck(event: asyncio.Event, payload: Payload) -> None:
    await event.wait()


async def _nothing() -> None:
    return None


def _one_life(close_with_work: bool) -> "list[weakref.ref[object]]":
    bridge: LoopThread[Resources] = LoopThread(resources)
    held = bridge.resources
    payload = Payload()
    limiter = held.limiter
    assert bridge.call(limiter.run, _echo, payload) is payload
    with pytest.raises(ValueError):
        bridge.call(limiter.run, _fail, payload)
    stuck = [bridge.submit(limiter.run, _stuck, held.forever, payload) for _ in range(5)]
    for future in stuck[:3]:
        future.cancel()
    if not close_with_work:  # cancel all of them, and let that be seen
        for future in stuck:
            future.cancel()
        bridge.call(_nothing)
    if close_with_work:
        # The lifespan's drain would wait for the stuck jobs for ever.
        bridge.call(_release, held.forever)
    bridge.close()
    refs: list[weakref.ref[object]] = [
        weakref.ref(bridge),
        weakref.ref(limiter),
        weakref.ref(held),
        weakref.ref(payload),
    ]
    return refs


async def _release(event: asyncio.Event) -> None:
    event.set()


@pytest.mark.parametrize("close_with_work", [False, True])
def test_a_closed_bridge_leaves_no_thread_and_no_object(close_with_work: bool) -> None:
    before = threading.active_count()
    refs: list[weakref.ref[object]] = []
    for _ in range(10):
        refs += _one_life(close_with_work)

    assert threading.active_count() == before
    gc.collect()
    assert alive(refs) == []


def test_a_lifespan_that_keeps_failing_leaves_no_thread() -> None:
    before = threading.active_count()
    attempts = 0

    @asynccontextmanager
    async def broken() -> AsyncGenerator[None, None]:
        nonlocal attempts
        attempts += 1
        if attempts:
            raise OSError("cannot connect")
        yield

    bridge: LoopThread[None] = LoopThread(broken)
    for _ in range(25):
        with pytest.raises(OSError):
            bridge.call(_nothing)

    assert attempts == 25
    assert threading.active_count() == before
    bridge.close()


def test_one_bridge_over_many_calls_and_cancelled_futures() -> None:
    bridge: LoopThread[Resources] = LoopThread(resources)
    held = bridge.resources

    def batch() -> None:
        for _ in range(100):
            assert bridge.call(held.limiter.run, _echo, Payload()) is not None
            with pytest.raises(ValueError):
                bridge.call(held.limiter.run, _fail, Payload())
            futures = [
                bridge.submit(held.limiter.run, _stuck, held.forever, Payload()) for _ in range(4)
            ]
            for future in futures:
                assert future.cancel()
        bridge.call(_idle)

    for _ in range(2):
        batch()
    before = footprint(bridge)
    for _ in range(3):
        batch()
    after = footprint(bridge)

    assert after - before <= TOLERANCE, (before, after)
    bridge.close()


async def _idle() -> None:
    """Return once every other task of the bridge's loop has ended or is waiting."""
    await settle()


def test_many_caller_threads_leave_nothing_behind() -> None:
    bridge: LoopThread[Resources] = LoopThread(resources)
    held = bridge.resources
    results: list[int] = []

    def use(number: int) -> None:
        bridge.call(held.limiter.run, _nothing)
        results.append(number)

    for _ in range(3):
        callers = [threading.Thread(target=use, args=(n,)) for n in range(20)]
        for caller in callers:
            caller.start()
        for caller in callers:
            caller.join(WAIT)

    assert len(results) == 60
    bridge.call(_idle)
    assert held.limiter.snapshot().in_flight == 0
    bridge.close()


async def test_many_collectors_leave_no_task_timer_or_registry_entry() -> None:
    clock = ManualClock()
    registry = CollectorRegistry()
    limiter = RateController(1, clock=clock, name="api")
    refs: list[weakref.ref[object]] = []

    for number in range(30):
        collector = LimitfulCollector([limiter], every=1, clock=clock)
        async with collector:
            registry.register(collector)
            await clock.advance(2)
            assert b'name="api"' in generate_latest(registry)
            if number % 2:
                closing = asyncio.create_task(collector.aclose(mode="cancel-pending"))
                await asyncio.sleep(0)
                closing.cancel()
                await asyncio.gather(closing, return_exceptions=True)
                del closing  # its traceback holds the collector
        registry.unregister(collector)
        refs.append(weakref.ref(collector))
        del collector

    await limiter.aclose()
    await assert_quiet(clock)
    assert alive(refs) == []
    assert list(registry.collect()) == []


async def test_one_collector_over_many_copies_and_failing_targets() -> None:
    clock = ManualClock()
    seen: list[object] = []

    class Broken:
        name = "broken"

        def snapshot(self) -> object:
            raise RuntimeError("no snapshot")

    loop = asyncio.get_running_loop()
    loop.set_exception_handler(lambda _loop, context: seen.append(context["message"]))
    limiter = RateController(1, clock=clock)
    collector = LimitfulCollector([limiter, Broken()], every=1, clock=clock)
    async with collector:

        async def batch() -> None:
            for _ in range(100):
                await limiter.run(_nothing)
                await clock.advance(1)
                list(collector.collect())
            seen.clear()

        for _ in range(2):
            await batch()
        before = footprint(collector)
        for _ in range(3):
            await batch()
        after = footprint(collector)
        assert after - before <= TOLERANCE, (before, after)

    await limiter.aclose()
    await assert_quiet(clock)
    loop.set_exception_handler(None)
