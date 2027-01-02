"""The random controller worlds again, now acted on from inside an event listener.

At random events the listener submits, cancels a caller, releases a job, starts
a shutdown or (throughput) calls `update` or `adjust_quota`, so that these land
in the middle of a pump. With an eager task factory (Python 3.12+) they reach
the controller before the listener returns. The same checks apply.
"""

import asyncio
import sys
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

import pytest
from _harden_core_helpers import World, run_seeds, seeds
from test_harden_rate_random import RateWorld
from test_harden_throughput_random import ThroughputWorld

from limitful import (
    ControllerClosedError,
    JobFinished,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
)

EAGER = (False, True) if sys.version_info >= (3, 12) else (False,)


class Meddler:
    """A listener that does things to the world it listens to."""

    def __init__(self, world: World) -> None:
        self.world = world
        self.depth = 0
        self.done = 0
        self.nudges: list[asyncio.Future[int]] = []

    def __call__(self, event: LimitfulEvent) -> None:
        world = self.world
        if not isinstance(event, (JobQueued, JobStarted, JobFinished, JobRejected)):
            return
        # Bounded, so that a refusal that submits cannot recurse for ever.
        if self.depth or self.done >= 30 or world.open or world.rng.random() >= 0.12:
            return
        self.depth += 1
        self.done += 1
        try:
            self.act()
        finally:
            self.depth -= 1

    def act(self) -> None:
        world, rng = self.world, self.world.rng
        choice = rng.random()
        if choice < 0.40:
            world.note("meddle: submit")
            world.submit(rng.choice(["run", "slot", "wrap", "retry-in", "retry-out"]))
        elif choice < 0.75:
            live = [call for call in world.calls.values() if call.task and not call.task.done()]
            if live:
                call = rng.choice(live)
                assert call.task is not None
                # A task cannot cancel itself from its own step and keep the books.
                if call.task is not asyncio.current_task():
                    call.task.cancel()
                    world.cancelled.add(call.key)
                    world.note(f"meddle: cancel {call.key}")
        elif choice < 0.89:
            world.release_one()
        elif choice < 0.93:
            if isinstance(world, ThroughputWorld):
                self.nudge(world)
        else:
            world.note("meddle: close")
            world.close_some()

    def nudge(self, world: ThroughputWorld) -> None:
        """Change nothing, by a call that pumps: the limits the world checks stand."""
        controller = world.controller
        call: Coroutine[Any, Any, int]
        if world.quota is not None and world.rng.random() < 0.5:
            world.note("meddle: adjust_quota")
            call = controller.adjust_quota(0)
        else:
            world.note("meddle: update")
            call = controller.update(max_queued=controller.snapshot().max_queued)
        self.nudges.append(asyncio.ensure_future(call))

    async def settle_nudges(self) -> None:
        for outcome in await asyncio.gather(*self.nudges, return_exceptions=True):
            if isinstance(outcome, BaseException):
                assert isinstance(outcome, ControllerClosedError), outcome


def _world(build: Callable[[int], Any], eager: bool) -> Callable[[int], Awaitable[World]]:
    async def make(seed: int) -> World:
        if eager and sys.version_info >= (3, 12):
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        world: Any = build(seed)
        # Last, so that the checking listeners see each event before the meddling.
        meddler = Meddler(world)
        world.controller.subscribe(meddler)
        for _ in range(world.rng.randint(10, 60)):
            await world.step()
        await world.finish()
        await meddler.settle_nudges()
        world.check_end()
        return world  # type: ignore[no-any-return]  # one of the two worlds

    return make


@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("batch", seeds(150), ids=lambda batch: f"from-{batch.start}")
@pytest.mark.parametrize("build", [RateWorld, ThroughputWorld], ids=["rate", "throughput"])
async def test_actions_from_inside_a_listener(
    build: Callable[[int], Any], batch: range, eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    await run_seeds(batch, _world(build, eager), loop_errors)
