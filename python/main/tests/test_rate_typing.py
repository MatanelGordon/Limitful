"""What the type checkers see. mypy and pyright check this file; pytest only runs it.

Each ignored line is a call that must not type-check: mypy fails on an unused ignore.
"""

from collections.abc import Callable, Coroutine
from typing import Any, assert_type

from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    Controller,
    Err,
    Ok,
    RateController,
    RateControllerSnapshot,
    StartEstimate,
    capture,
)


async def _lookup(user_id: int, verbose: bool = False) -> str:
    return f"{user_id}:{verbose}"


async def _no_arguments() -> None:
    return None


async def _through_the_protocol(controller: Controller) -> str:
    return await controller.run(_lookup, 1)


async def test_run_checks_arguments_and_keeps_the_result_type() -> None:
    async with RateController(1) as controller:
        assert_type(await controller.run(_lookup, 1), str)
        assert_type(await controller.run(_lookup, 1, True, id="x", priority=2, deadline=1), str)
        assert_type(await controller.run(_no_arguments), None)
        outcome = await capture(controller.run(_lookup, 2))
        assert_type(outcome, Ok[str] | Err)
        assert await _through_the_protocol(controller) == "1:False"


async def test_wrap_keeps_the_signature_in_both_forms() -> None:
    async with RateController(1) as controller:
        wrapped = controller.wrap(_lookup)
        assert_type(await wrapped(1), str)
        assert_type(await wrapped(user_id=1, verbose=True), str)

        @controller.wrap
        async def bare(left: int, right: int) -> int:
            return left + right

        @controller.wrap(name="sum")
        async def named(left: int, right: int) -> int:
            return left + right

        checked: Callable[[int, int], Coroutine[Any, Any, int]] = bare
        assert checked is bare
        assert_type(await bare(1, 2), int)
        assert_type(await named(left=1, right=2), int)


async def test_queries_and_snapshot_are_typed() -> None:
    controller = RateController(2)
    assert_type(controller.can_start_now(priority=1), bool)
    assert_type(controller.estimated_start_at(), StartEstimate | None)
    assert_type(controller.snapshot(), RateControllerSnapshot)
    assert_type(controller.options.concurrency, int)
    await controller.aclose()


async def _never_called(controller: RateController) -> None:
    """Calls that a type checker must reject."""
    await controller.run(_lookup, "one")  # type: ignore[arg-type]  # wrong argument type
    await controller.run(_lookup)  # type: ignore[arg-type]  # missing argument
    await controller.run(_lookup, 1, timeout=3)  # type: ignore[call-arg]  # unknown option
    await controller.run(_lookup, 1, priority="high")  # type: ignore[arg-type]  # wrong type
    await controller.wrap(_lookup)("one")  # type: ignore[arg-type]  # wrong argument type
    controller.can_start_now(timeout=1)  # type: ignore[call-arg]  # unknown option
