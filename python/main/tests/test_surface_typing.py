"""What the type checkers see of `slot`, `map` and the wrapper options.

mypy and pyright check this file; pytest runs the positive half. Each ignored line
is a call that must not type-check: both checkers report an ignore that hides nothing.
"""

# pyright: strict, reportUnnecessaryTypeIgnoreComment=error

from collections.abc import AsyncIterator, Callable, Coroutine, Hashable
from typing import Any, assert_type

from _core_helpers import clean_loop  # noqa: F401  # pyright: ignore[reportUnusedImport]

from limitful import Err, JobInfo, Ok, RateController


async def _length(text: str) -> int:
    return len(text)


async def _pair(left: int, right: int = 0) -> str:
    return f"{left}{right}"


async def test_slot_yields_the_job_info() -> None:
    controller = RateController(1)
    async with controller.slot() as job:
        assert_type(job, JobInfo)
    async with controller.slot(id="x", priority=1, deadline=2.0) as job:
        assert_type(job, JobInfo)
    await controller.aclose()


async def test_map_keeps_the_result_type() -> None:
    controller = RateController(2)
    async with controller.map(_length, ["a"]) as results:
        assert_type(results, AsyncIterator[int])
        assert_type(await anext(results), int)
    async with controller.map(_length, iter(["a"]), max_pending=1, capture=False) as results:
        assert_type(results, AsyncIterator[int])
    async with controller.map(_length, ("a",), capture=True) as outcomes:
        assert_type(outcomes, AsyncIterator[Ok[int] | Err])
    await controller.aclose()


async def test_the_wrapper_options_keep_the_signature() -> None:
    controller = RateController(1)
    plain = controller.wrap(_pair, deduplicate_by=lambda left, right=0: (left, right))
    shared = controller.wrap(_pair, name="pair", share_job_by=lambda left, right=0: left)
    neither = controller.wrap(_pair, deduplicate_by=None)

    checked: Callable[[str], Coroutine[Any, Any, int]] = controller.wrap(_length, share_job_by=_key)
    assert_type(await plain(1), str)
    assert_type(await shared(left=1, right=2), str)
    assert_type(await neither(2), str)
    assert_type(await checked("abc"), int)
    await controller.aclose()


def _key(text: str) -> Hashable:
    return text


def _number_key(number: int) -> Hashable:
    return number


async def _never_called(  # pyright: ignore[reportUnusedFunction]
    controller: RateController,
) -> None:
    """Calls that a type checker must reject."""
    controller.slot(cost=2)  # type: ignore[call-arg]  # a rate controller has no cost
    controller.slot(timeout=1)  # type: ignore[call-arg]  # unknown option
    async with controller.slot() as job:
        _ = job.missing  # type: ignore[attr-defined]  # not part of JobInfo

    controller.map(_pair_without_default, [1])  # type: ignore[arg-type]  # two arguments
    controller.map(_length, [1])  # type: ignore[arg-type]  # wrong item type
    controller.map(_length, ["a"], priority=1)  # type: ignore[call-overload]  # no job options
    controller.map(_length, ["a"], capture="yes")  # type: ignore[call-overload]  # not a bool

    controller.wrap(_length, deduplicate_by=_key, share_job_by=_key)  # type: ignore[call-overload]  # exclusive
    controller.wrap(_length, deduplicate_by=_number_key)  # type: ignore[arg-type]  # wrong parameters
    # One line for both: pyright rejects the `wrap`, while mypy accepts it, types the
    # wrapper as `(Never) -> int` and rejects the call.
    await controller.wrap(_length, share_job_by=_number_key)("a")  # type: ignore[arg-type]
    controller.wrap(deduplicate_by=_key)  # type: ignore[call-overload]  # the factory takes name only
    controller.wrap(share_job_by=_key)  # type: ignore[call-overload]  # the factory takes name only
    await controller.wrap(_length, share_job_by=_key)("a", deadline=1.0)  # type: ignore[call-arg]  # no job options
    await controller.run(_length, "a", share_job_by=_key)  # type: ignore[call-arg]  # not a job option


async def _pair_without_default(left: int, right: int) -> str:
    return f"{left}{right}"
