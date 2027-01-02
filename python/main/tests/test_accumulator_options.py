"""Construction: required arguments, validation, and inferred types."""

from collections.abc import Mapping, Sequence
from typing import Any, assert_type

import pytest

from limitful import (
    AsyncAccumulator,
    Compensation,
    Reject,
    UnboundedWait,
    WeightedAsyncAccumulator,
)


async def positional(items: Sequence[str]) -> list[int | Exception]:
    return [len(item) for item in items]


async def keyed(items: Sequence[str]) -> Mapping[int, float | Exception]:
    return {len(item): 1.0 for item in items}


async def undo(context: Compensation[str, int]) -> None:
    return None


async def test_types_are_inferred() -> None:
    plain = AsyncAccumulator(positional, max_batch_size=2, accumulation_interval=1.0)
    assert_type(plain, AsyncAccumulator[str, int])
    by_key = AsyncAccumulator(keyed, key=len, max_batch_size=2, accumulation_interval=1.0)
    assert_type(by_key, AsyncAccumulator[str, float])
    heavy = WeightedAsyncAccumulator(
        positional,
        weight=len,
        max_batch_weight=10,
        over_max="reject",
        accumulation_interval=1.0,
        compensate=undo,
    )
    assert_type(heavy, WeightedAsyncAccumulator[str, int])
    heavy_by_key = WeightedAsyncAccumulator(
        keyed,
        key=len,
        weight=len,
        max_batch_weight=10,
        over_max="run-alone",
        accumulation_interval=1.0,
    )
    assert_type(heavy_by_key, WeightedAsyncAccumulator[str, float])

    async def use() -> None:
        assert_type(await plain.submit("a"), int)
        assert_type(await heavy_by_key.submit("a"), float)

    assert callable(use)


# The required keywords are required by the type checker and at run time. Each
# ignore is checked by mypy's `warn_unused_ignores`.
async def test_required_arguments() -> None:
    with pytest.raises(TypeError):
        AsyncAccumulator(positional, accumulation_interval=1.0)  # type: ignore[call-overload]  # max_batch_size is required
    with pytest.raises(TypeError):
        AsyncAccumulator(positional, max_batch_size=1)  # type: ignore[call-overload]  # accumulation_interval is required
    with pytest.raises(TypeError):
        WeightedAsyncAccumulator(  # type: ignore[call-overload]  # weight is required
            positional, max_batch_weight=1, over_max="reject", accumulation_interval=1.0
        )
    with pytest.raises(TypeError):
        WeightedAsyncAccumulator(  # type: ignore[call-overload]  # max_batch_weight is required
            positional, weight=len, over_max="reject", accumulation_interval=1.0
        )
    with pytest.raises(TypeError):
        WeightedAsyncAccumulator(  # type: ignore[call-overload]  # over_max is required
            positional, weight=len, max_batch_weight=1, accumulation_interval=1.0
        )


PLAIN: dict[str, Any] = {"max_batch_size": 2, "accumulation_interval": 1.0}
WEIGHTED: dict[str, Any] = {
    "weight": len,
    "max_batch_weight": 5,
    "over_max": "reject",
    "accumulation_interval": 1.0,
}


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"max_batch_size": 0}, ValueError),
        ({"max_batch_size": 1.5}, TypeError),
        ({"max_batch_size": None}, TypeError),
        ({"accumulation_interval": 0}, ValueError),
        ({"accumulation_interval": "1"}, TypeError),
        ({"max_queued": 0}, ValueError),
        ({"max_concurrent_batches": 0}, ValueError),
        ({"mismatch": "ignore"}, ValueError),
        ({"mismatch": "fail-missing", "key": len}, ValueError),
        ({"overflow": "wait"}, TypeError),
        ({"pre_admission_timeout": 0}, ValueError),
        ({"queue_wait_timeout": -1}, ValueError),
        ({"item_execution_timeout": 0}, ValueError),
        ({"batch_execution_timeout": 0}, ValueError),
        ({"compensate": 1}, TypeError),
        ({"controller": object()}, TypeError),
        ({"key": "id"}, TypeError),
        ({"key": positional}, TypeError),
        ({"name": ""}, ValueError),
        ({"surprise": 1}, TypeError),
    ],
)
def test_bad_options_are_refused(options: dict[str, Any], error: type[Exception]) -> None:
    with pytest.raises(error):
        AsyncAccumulator(positional, **{**PLAIN, **options})


@pytest.mark.parametrize(
    ("options", "error"),
    [
        ({"max_batch_weight": 0}, ValueError),
        ({"max_batch_size": 0}, ValueError),
        ({"over_max": "split"}, ValueError),
        ({"weight": 3}, TypeError),
        ({"weight": positional}, TypeError),
    ],
)
def test_bad_weighted_options_are_refused(options: dict[str, Any], error: type[Exception]) -> None:
    with pytest.raises(error):
        WeightedAsyncAccumulator(positional, **{**WEIGHTED, **options})


def test_the_batch_must_be_a_function() -> None:
    with pytest.raises(TypeError):
        AsyncAccumulator("batch", **PLAIN)  # type: ignore[call-overload]  # the point of the test


@pytest.mark.parametrize("overflow", [Reject(), UnboundedWait()])
def test_construction_needs_no_event_loop(overflow: Reject | UnboundedWait) -> None:
    acc = AsyncAccumulator(positional, overflow=overflow, **PLAIN)
    assert acc.snapshot().queued == 0
    assert acc.name.startswith("accumulator-")
