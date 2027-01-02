"""What the type checkers see. mypy and pyright check this file; pytest only runs it.

Each ignored line is a call that must not type-check: mypy fails on an unused ignore.
"""

from typing import assert_type

from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    DynamicGroupController,
    DynamicSnapshot,
    Err,
    GroupConfig,
    Ok,
    RateControllerSnapshot,
    StartEstimate,
    ThroughputControllerSnapshot,
    capture,
)


async def _lookup(user_id: int, verbose: bool = False) -> str:
    return f"{user_id}:{verbose}"


def _controller() -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=lambda key: GroupConfig.rate(1, max_queued=1),
        idle_time_to_live=60,
        max_active_groups=2,
    )


async def test_run_checks_arguments_and_keeps_the_result_type() -> None:
    async with _controller() as controller:
        assert_type(await controller.run(_lookup, 1, group="a"), str)
        assert_type(
            await controller.run(_lookup, 1, True, group="a", id="x", priority=2, deadline=1),
            str,
        )
        outcome = await capture(controller.run(_lookup, 2, group="a"))
        assert_type(outcome, Ok[str] | Err)


async def test_wrap_keeps_the_signature() -> None:
    async with _controller() as controller:
        wrapped = controller.wrap(_lookup, group_by=lambda user_id, verbose=False: str(user_id))
        assert_type(await wrapped(1), str)
        assert_type(await wrapped(user_id=1, verbose=True), str)


async def test_queries_and_snapshots_are_typed() -> None:
    controller = _controller()
    assert_type(controller.can_start_now("a", priority=1), bool)
    assert_type(controller.estimated_start_at("a"), StartEstimate | None)
    assert_type(controller.snapshot(), DynamicSnapshot)
    assert_type(controller.snapshot().totals.accepted, int)
    assert_type(
        controller.group_snapshot("a"), RateControllerSnapshot | ThroughputControllerSnapshot | None
    )
    assert_type(controller.options.max_active_groups, int)
    await controller.aclose()


async def _never_called(controller: DynamicGroupController) -> None:
    """Calls that a type checker must reject."""
    await controller.run(_lookup, "one", group="a")  # type: ignore[arg-type]  # wrong type
    await controller.run(_lookup, group="a")  # type: ignore[arg-type]  # missing argument
    await controller.run(_lookup, 1)  # type: ignore[call-arg]  # no group
    await controller.run(_lookup, 1, group="a", timeout=3)  # type: ignore[call-arg]  # unknown
    controller.can_start_now()  # type: ignore[call-arg]  # no group
    controller.wrap(_lookup)  # type: ignore[call-overload]  # no group_by
    wrapped = controller.wrap(_lookup, group_by=lambda user_id, verbose=False: "a")
    await wrapped("one")  # type: ignore[arg-type]  # wrong argument type
