"""What the type checkers see. mypy and pyright check this file; pytest only runs it.

Each ignored line is a call that must not type-check: both checkers fail on an unused
ignore.
"""

# pyright: reportUnnecessaryTypeIgnoreComment=error

from collections.abc import Callable, Coroutine
from typing import Any, assert_type

from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    Controller,
    Err,
    FixedWindow,
    JobOptions,
    ManualQuota,
    Ok,
    QuotaSnapshot,
    SlidingWindow,
    StartEstimate,
    ThroughputController,
    ThroughputControllerSnapshot,
    TokenBucket,
    capture,
)


async def _lookup(user_id: int, verbose: bool = False) -> str:
    return f"{user_id}:{verbose}"


async def _no_arguments() -> None:
    return None


async def _through_the_protocol(controller: Controller) -> str:
    return await controller.run(_lookup, 1)


def _controller() -> ThroughputController:
    return ThroughputController(100, 1.0, strategy=SlidingWindow())


async def test_run_checks_arguments_and_keeps_the_result_type() -> None:
    options: JobOptions = {"cost": 2, "priority": 1, "id": "x", "deadline": 1}
    async with _controller() as controller:
        assert_type(await controller.run(_lookup, 1), str)
        assert_type(await controller.run(_lookup, 1, True, cost=3), str)
        assert_type(await controller.run(_lookup, 1, **options), str)
        assert_type(await controller.run(_no_arguments), None)
        outcome = await capture(controller.run(_lookup, 2))
        assert_type(outcome, Ok[str] | Err)
        assert await _through_the_protocol(controller) == "1:False"


async def test_wrap_keeps_the_signature_in_both_forms() -> None:
    async with _controller() as controller:
        wrapped = controller.wrap(_lookup)
        assert_type(await wrapped(1), str)
        assert_type(await wrapped(user_id=1, verbose=True), str)

        @controller.wrap(name="sum")
        async def named(left: int, right: int) -> int:
            return left + right

        checked: Callable[[int, int], Coroutine[Any, Any, int]] = named
        assert checked is named
        assert_type(await named(left=1, right=2), int)


async def test_queries_updates_and_snapshot_are_typed() -> None:
    controller = ThroughputController(
        2,
        1.0,
        strategy=TokenBucket(capacity=2),
        quota=ManualQuota(capacity=2, initial_credits=2),
    )
    assert_type(controller.can_start_now(cost=1), bool)
    assert_type(controller.estimated_start_at(cost=1), StartEstimate | None)
    snapshot = controller.snapshot()
    assert_type(snapshot, ThroughputControllerSnapshot)
    assert_type(snapshot.quota, QuotaSnapshot | None)
    assert_type(snapshot.strategy, FixedWindow | SlidingWindow | TokenBucket)
    assert_type(controller.options.limit, int)
    assert_type(await controller.update(limit=3, per=2, strategy=FixedWindow()), int)
    assert_type(await controller.adjust_quota(-1), int)
    await controller.aclose()


async def _never_called(controller: ThroughputController) -> None:
    """Calls that a type checker must reject."""
    ThroughputController(1, 1.0)  # type: ignore[call-arg]  # strategy is required
    ThroughputController(1, 1.0, SlidingWindow())  # type: ignore[call-arg]  # keyword only
    ThroughputController(1, 1.0, strategy=SlidingWindow)  # type: ignore[arg-type]  # the class
    await controller.run(_lookup, "one")  # type: ignore[arg-type]  # wrong argument type
    await controller.run(_lookup)  # type: ignore[arg-type]  # missing argument
    await controller.run(_lookup, 1, timeout=3)  # type: ignore[call-arg]  # unknown option
    await controller.run(_lookup, 1, cost="many")  # type: ignore[arg-type]  # wrong type
    controller.can_start_now(timeout=1)  # type: ignore[call-arg]  # unknown option
    await controller.update(quota=None)  # type: ignore[call-arg]  # not live-updatable
    await controller.adjust_quota(1.5)  # type: ignore[arg-type]  # whole credits only
