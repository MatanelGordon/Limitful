"""The work of one job does not grow with the number of idle groups: counted, not timed."""

from collections.abc import Iterator
from contextlib import contextmanager

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _dynamic_helpers import TTL, build, noop

from limitful import DynamicGroupController, GroupCapacityReachedError
from limitful._scheduler import Scheduler
from limitful.testing import EventRecorder, ManualClock

GROUPS = 10_000


@contextmanager
def visited(monkeypatch: pytest.MonkeyPatch) -> Iterator[set[str]]:
    """The groups whose scheduler had anything at all read from it."""
    seen: set[str] = set()
    read = object.__getattribute__

    def spy(scheduler: Scheduler, name: str) -> object:
        seen.add(read(scheduler, "group"))
        return read(scheduler, name)

    with monkeypatch.context() as patch:
        patch.setattr(Scheduler, "__getattribute__", spy, raising=False)
        yield seen


async def crowd(clock: ManualClock, *, global_concurrency: int | None) -> DynamicGroupController:
    controller = build(clock=clock, max_active_groups=GROUPS, global_concurrency=global_concurrency)
    # One after another: a backlog under a ceiling would make filling it quadratic.
    for n in range(GROUPS):
        await controller.run(noop, group=f"g{n}")
    assert controller.snapshot().active_groups == GROUPS
    return controller


@pytest.mark.parametrize("global_concurrency", [None, 4])
async def test_one_job_visits_only_its_own_group(
    global_concurrency: int | None, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    controller = await crowd(clock, global_concurrency=global_concurrency)

    with visited(monkeypatch) as seen:
        await controller.run(noop, group="g5000")
        assert controller.can_start_now("g7")
        assert controller.group_snapshot("g9") is not None
        with pytest.raises(GroupCapacityReachedError):
            await controller.run(noop, group="newcomer")
        totals = controller.snapshot().totals

    # "g5000" ran, "g7" and "g9" were asked about. The refusal re-checks nothing,
    # since every group is listed as idle.
    assert seen == {"g5000", "g7", "g9"}
    assert totals.succeeded == GROUPS + 1
    await controller.aclose()


async def test_one_expiry_visits_only_the_group_that_is_due(
    clock: ManualClock, monkeypatch: pytest.MonkeyPatch, recorder: EventRecorder
) -> None:
    controller = build(clock=clock, max_active_groups=GROUPS)
    await controller.run(noop, group="old")
    await clock.advance(TTL / 2)
    for n in range(GROUPS - 1):
        await controller.run(noop, group=f"g{n}")

    with visited(monkeypatch) as seen:
        await clock.advance(TTL / 2)

    assert seen == {"old"}
    assert controller.snapshot().active_groups == GROUPS - 1
    await controller.aclose()
