"""What the type checkers see. mypy and pyright check this file; pytest only runs it.

Each ignored line is a call that must not type-check. mypy fails on an unused ignore,
and the setting below makes pyright do the same.
"""

# pyright: reportUnnecessaryTypeIgnoreComment=true

from collections.abc import Callable, Coroutine, Mapping
from typing import Any, assert_type

from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    Controller,
    Err,
    Group,
    GroupedRateController,
    GroupedSnapshot,
    Ok,
    RateControllerSnapshot,
    RateJobOptions,
    StartEstimate,
    capture,
)


async def _lookup(user_id: int, verbose: bool = False) -> str:
    return f"{user_id}:{verbose}"


async def _no_arguments() -> None:
    return None


def _plan(user_id: int, verbose: bool = False) -> str:
    return "free"


def _controller() -> GroupedRateController:
    return GroupedRateController(groups={"free": Group(concurrency=1)}, default_group="free")


async def test_run_checks_arguments_and_keeps_the_result_type() -> None:
    options: RateJobOptions = {"priority": 1}
    async with _controller() as controller:
        assert_type(await controller.run(_lookup, 1, group="free"), str)
        assert_type(
            await controller.run(_lookup, 1, True, group="free", id="x", priority=2, deadline=1),
            str,
        )
        assert_type(await controller.run(_lookup, 1, group="free", **options), str)
        assert_type(await controller.run(_no_arguments, group="free"), None)
        outcome = await capture(controller.run(_lookup, 2, group="free"))
        assert_type(outcome, Ok[str] | Err)


async def test_wrap_keeps_the_signature() -> None:
    async with _controller() as controller:
        routed = controller.wrap(_lookup, group_by=_plan)
        checked: Callable[[int, bool], Coroutine[Any, Any, str]] = routed
        assert checked is routed
        assert_type(await routed(1), str)
        assert_type(await routed(user_id=1, verbose=True), str)
        named = controller.wrap(_lookup, group_by=lambda user_id, verbose=False: "free", name="n")
        assert_type(await named(1), str)


async def test_queries_options_and_snapshot_are_typed() -> None:
    controller = _controller()
    assert_type(controller.can_start_now("free", priority=1), bool)
    assert_type(controller.estimated_start_at("free"), StartEstimate | None)
    snapshot = controller.snapshot()
    assert_type(snapshot, GroupedSnapshot)
    assert_type(snapshot.groups, Mapping[str, RateControllerSnapshot])
    assert_type(snapshot.in_flight, int)
    assert_type(snapshot.global_concurrency, int | None)
    assert_type(controller.options.groups, Mapping[str, Group])
    assert_type(controller.options.default_group, str | None)
    await controller.aclose()


async def _never_called(controller: GroupedRateController) -> None:
    """Calls that a type checker must reject."""
    await controller.run(_lookup, "one", group="free")  # type: ignore[arg-type]  # wrong argument type
    await controller.run(_lookup, 1)  # type: ignore[call-arg]  # no group
    await controller.run(_lookup, 1, group=3)  # type: ignore[arg-type]  # group is a str
    await controller.run(_lookup, 1, group="free", cost=2)  # type: ignore[call-arg]  # no cost
    await controller.run(_lookup, 1, group="free", timeout=3)  # type: ignore[call-arg]  # unknown option
    await controller.wrap(_lookup, group_by=_plan)("one")  # type: ignore[arg-type]  # wrong argument type
    controller.wrap(_lookup)  # type: ignore[call-arg]  # no group_by
    controller.can_start_now()  # type: ignore[call-arg]  # no group
    controller.estimated_start_at()  # type: ignore[call-arg]  # no group
    GroupedRateController(groups={"a": 1})  # type: ignore[dict-item]  # not a Group
    GroupedRateController(groups={}, adaptive=1)  # type: ignore[call-arg]  # not wired yet
    controller.wrap(_lookup, group_by=_plan, deduplicate_by=_plan)  # type: ignore[call-arg]  # not wired yet
    _borrow(controller)  # type: ignore[arg-type]  # `run` needs a group, so not a Controller


def _borrow(controller: Controller) -> None:
    """Something that borrows a peer controller."""


async def _wrong_group_by(controller: GroupedRateController) -> None:
    """A `group_by` with other parameters, or returning no str, does not type-check."""

    def by_name(name: str) -> str:
        return name

    def numbered(user_id: int, verbose: bool = False) -> int:
        return user_id

    # mypy widens the parameters to fit both instead of refusing; pyright refuses.
    controller.wrap(_lookup, group_by=by_name)  # pyright: ignore[reportArgumentType]
    controller.wrap(_lookup, group_by=numbered)  # type: ignore[arg-type]  # not a str
