"""`slot` and the wrapper options wired over controllers that have a queue per group.

The two subclasses are the recipe the later tickets follow; they are not the public surface.
"""

import asyncio
import functools
from collections.abc import Awaitable, Callable, Coroutine, Hashable
from typing import Any, cast

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _dynamic_helpers import TTL, rate
from _surface_helpers import ticks

from limitful import AlreadyQueuedError, DynamicGroupController, Group, GroupedRateController
from limitful._options import ParsedJobOptions
from limitful._scheduler import (
    SLOT_TASK_NAME,
    CallerExecution,
    CallerSlot,
    Job,
    Scheduler,
    wrapped_calls,
)
from limitful.testing import ManualClock, settle


class _Grouped(GroupedRateController):
    def slot_of(self, group: str) -> CallerSlot:
        options = ParsedJobOptions()

        def submit(execution: CallerExecution) -> tuple[Scheduler, Job]:
            self._bind_loop()
            queue = self._route(group, options, SLOT_TASK_NAME)
            return queue, queue.submit(execution, options, task_name=SLOT_TASK_NAME)

        return CallerSlot(submit, controller=self.name)


class _Dynamic(DynamicGroupController):
    def slot_of(self, group: str) -> CallerSlot:
        options = ParsedJobOptions()

        def submit(execution: CallerExecution) -> tuple[Scheduler, Job]:
            self._bind_loop()
            self._require_accepting(SLOT_TASK_NAME, None, group)
            return self._enter(
                group,
                SLOT_TASK_NAME,
                None,
                lambda child: (
                    child.scheduler,
                    child.scheduler.submit(execution, options, task_name=SLOT_TASK_NAME),
                ),
            )

        return CallerSlot(submit, controller=self.name)

    def wrapped(
        self,
        fn: Callable[[str], Awaitable[str]],
        *,
        deduplicate_by: Callable[[str], Hashable] | None = None,
        share_job_by: Callable[[str], Hashable] | None = None,
    ) -> Callable[[str], Coroutine[Any, Any, str]]:
        calls = wrapped_calls(
            deduplicate_by=deduplicate_by,
            share_job_by=share_job_by,
            hub=self._hub,
            clock=self._clock,
        )

        async def wrapper(group: str) -> str:
            self._bind_loop()
            self._require_accepting("wrapped", None, group)
            call = functools.partial(fn, group)
            owner, job = self._enter(
                group,
                "wrapped",
                None,
                lambda child: calls.start(
                    child.scheduler, call, ((group,), {}), controller=self.name, task_name="wrapped"
                ),
            )
            return cast("str", await owner.join(job))

        return wrapper


async def test_a_grouped_slot_holds_its_groups_limit_and_the_drain_waits_for_it() -> None:
    controller = _Grouped(groups={"a": Group(concurrency=1)})
    block = controller.slot_of("a")
    async with block as info:
        assert info.group == "a"
        second = asyncio.create_task(controller.run(ticks, 1, group="a"))
        closing = asyncio.create_task(controller.aclose())
        await settle()
        assert not second.done() and not closing.done()
    await second
    await closing


async def test_a_dynamic_group_is_not_dropped_while_a_slot_of_it_is_open(
    clock: ManualClock,
) -> None:
    controller = _Dynamic(
        configure_group=rate(), idle_time_to_live=TTL, max_active_groups=1, clock=clock
    )
    async with controller.slot_of("a"):
        await clock.advance(TTL * 2)
        assert controller.snapshot().active_groups == 1
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()
    assert clock.pending_timers == 0


async def test_wrapper_options_work_on_a_queue_made_on_demand() -> None:
    controller = _Dynamic(configure_group=rate(), idle_time_to_live=TTL, max_active_groups=2)
    gate = asyncio.Event()
    ran: list[str] = []

    async def load(group: str) -> str:
        ran.append(group)
        await gate.wait()
        return group

    shared = controller.wrapped(load, share_job_by=lambda group: group)
    unique = controller.wrapped(load, deduplicate_by=lambda group: group)
    first = asyncio.create_task(shared("a"))
    second = asyncio.create_task(shared("a"))
    await ticks(3)
    queued = asyncio.create_task(unique("a"))
    await ticks(3)
    with pytest.raises(AlreadyQueuedError):
        await unique("a")
    gate.set()
    assert [await first, await second, await queued] == ["a", "a", "a"]
    assert ran == ["a", "a"]
    await controller.aclose()
