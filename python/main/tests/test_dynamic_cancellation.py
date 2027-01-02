"""Cancel the caller of every public await at each turn of the loop."""

import asyncio
from collections.abc import Callable, Coroutine
from typing import Any, Literal

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, build, noop, ticks

from limitful import DynamicGroupController, GroupConfig, StateChanged, Wait
from limitful.testing import EventRecorder, ManualClock, settle

TICKS = range(8)
Submit = Callable[[DynamicGroupController, Bench, str], Coroutine[Any, Any, str]]


def by_run(controller: DynamicGroupController, bench: Bench, name: str) -> Coroutine[Any, Any, str]:
    return controller.run(bench.job, name, group="acme")


def by_wrapper(
    controller: DynamicGroupController, bench: Bench, name: str
) -> Coroutine[Any, Any, str]:
    return controller.wrap(bench.job, group_by=lambda name: "acme")(name)


def one_of_each(clock: ManualClock) -> DynamicGroupController:
    """One running, one queued and one waiting place."""
    return build(
        lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=1)), clock=clock
    )


async def expect_clean(controller: DynamicGroupController, clock: ManualClock) -> None:
    """Nothing held: the group is empty, then expires, and no timer is left."""
    await settle()
    snapshot = controller.group_snapshot("acme")
    if snapshot is not None:
        assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (0, 0, 0)
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    assert clock.pending_timers == 0


@pytest.mark.parametrize("submit", [by_run, by_wrapper])
@pytest.mark.parametrize("ahead", [0, 1, 2], ids=["running", "queued", "waiting"])
@pytest.mark.parametrize("after", TICKS)
async def test_cancelling_a_submission_leaves_nothing(
    submit: Submit, ahead: int, after: int, clock: ManualClock
) -> None:
    bench = Bench()
    controller = one_of_each(clock)
    others = [spawn(controller.run(bench.job, f"o{n}", group="acme")) for n in range(ahead)]
    await settle()
    victim = spawn(submit(controller, bench, "victim"))

    await ticks(after)
    victim.cancel()
    await settle()

    assert victim.cancelled()
    bench.release_all()
    assert await asyncio.gather(*others) == [f"o{n}" for n in range(ahead)]
    await expect_clean(controller, clock)
    assert ("victim" in bench.started) is (ahead == 0 and after > 0)
    await controller.aclose()


@pytest.mark.parametrize("after", TICKS)
async def test_cancelling_a_caller_as_its_job_ends_leaves_nothing(
    after: int, clock: ManualClock
) -> None:
    bench = Bench()
    controller = build(clock=clock)
    victim = spawn(controller.run(bench.job, "victim", group="acme"))
    follower = spawn(controller.run(bench.job, "next", group="acme"))
    await settle()
    bench.release("victim", "next")

    await ticks(after)
    victim.cancel()

    await asyncio.gather(victim, return_exceptions=True)
    assert await follower == "next"
    await expect_clean(controller, clock)
    await controller.aclose()


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
@pytest.mark.parametrize("after", TICKS)
async def test_cancelling_aclose_stops_the_wait_not_the_shutdown(
    mode: Literal["drain", "cancel-pending"],
    after: int,
    clock: ManualClock,
    recorder: EventRecorder,
) -> None:
    bench = Bench()
    controller = build(clock=clock)
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.stubborn, "a", group="acme"))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode=mode))

    await ticks(after)
    closing.cancel()
    await settle()

    assert after == 0 or recorder.of_type(StateChanged)
    if mode == "drain":
        running.cancel()  # a drain without a period would wait for the job for ever
    bench.release("a")
    await controller.aclose(mode=mode)  # with no turn at all, nothing had started
    await asyncio.gather(running, return_exceptions=True)
    assert recorder.of_type(StateChanged)[-1].current == "closed"
    assert controller.snapshot().active_groups == 0
    assert clock.pending_timers == 0


@pytest.mark.parametrize("after", TICKS)
async def test_cancelling_a_block_while_it_exits(
    after: int, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(clock=clock)
    controller.subscribe(recorder)

    async def use() -> str:
        async with controller:
            await controller.run(noop, group="acme")
            held.append(spawn(controller.run(bench.job, "a", group="acme")))
            await ticks(2)  # let it be admitted before the block is left
        return "left"

    held: list[asyncio.Task[str]] = []
    user = spawn(use())
    await settle()
    await ticks(after)
    user.cancel()
    await settle()
    assert user.cancelled()

    bench.release_all()
    assert await held[0] == "a"
    await controller.aclose()
    assert recorder.of_type(StateChanged)[-1].current == "closed"
    assert clock.pending_timers == 0


@pytest.mark.parametrize("after", TICKS)
async def test_cancelling_the_entry_of_a_block(after: int) -> None:
    controller = build()

    async def use() -> str:
        async with controller:
            await asyncio.Event().wait()
        return "never"

    user = spawn(use())
    await ticks(after)
    user.cancel()
    await settle()

    assert user.cancelled()
    await controller.aclose()


async def test_the_callers_own_timeout_cancels_the_job(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(clock=clock)

    async def use() -> str:
        async with asyncio.timeout(0):
            await controller.run(bench.job, "a", group="acme")
        return "never"

    with pytest.raises(TimeoutError):
        await use()

    await expect_clean(controller, clock)
    await controller.aclose()
