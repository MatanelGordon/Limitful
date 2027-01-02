"""How a `map` ends: never quietly short, and never endless after shutdown."""

import itertools
from collections.abc import Iterator

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _surface_helpers import assert_nothing_left, double

from limitful import ControllerClosedError, Err, Ok, RateController, TaskFailedError, capture
from limitful.testing import ManualClock


async def _ends_the_stream(item: int) -> int:
    if item == 2:
        raise StopAsyncIteration
    return item


async def test_a_mapped_stop_async_iteration_is_a_failure_not_the_end(
    clock: ManualClock,
) -> None:
    controller = RateController(2, clock=clock)
    seen: list[int] = []

    with pytest.raises(RuntimeError, match="StopAsyncIteration") as raised:
        async with controller.map(_ends_the_stream, range(10)) as results:
            async for result in results:
                seen.append(result)

    assert isinstance(raised.value.__cause__, StopAsyncIteration)
    assert seen == [0, 1]
    await assert_nothing_left(controller, clock)


async def test_that_failure_still_counts_as_the_jobs_own(clock: ManualClock) -> None:
    controller = RateController(2, clock=clock)

    async def consume() -> None:
        async with controller.map(_ends_the_stream, range(5)) as results:
            async for _ in results:
                pass

    outcome = await capture(consume())

    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert isinstance(outcome.error.cause, RuntimeError)


@pytest.mark.parametrize("keep_going", [False, True], ids=["raise", "capture"])
async def test_an_input_that_raises_stop_async_iteration_is_a_failure(
    clock: ManualClock, keep_going: bool
) -> None:
    controller = RateController(2, clock=clock)
    failure = StopAsyncIteration("the source stream ran dry")

    def items() -> Iterator[int]:
        yield 1
        raise failure

    seen: list[object] = []
    with pytest.raises(RuntimeError, match="input") as raised:
        if keep_going:
            async with controller.map(double, items(), capture=True) as outcomes:
                async for outcome in outcomes:
                    seen.append(outcome)
        else:
            async with controller.map(double, items()) as results:
                async for result in results:
                    seen.append(result)

    assert raised.value.__cause__ is failure
    assert seen == ([Ok(2)] if keep_going else [2])
    await assert_nothing_left(controller, clock)


async def test_capture_over_an_endless_input_stops_after_one_closed_outcome(
    clock: ManualClock,
) -> None:
    controller = RateController(2, clock=clock)
    seen: list[object] = []

    async with controller.map(double, itertools.count(), capture=True) as outcomes:
        seen.append(await anext(outcomes))
        await controller.aclose()
        async for outcome in outcomes:
            seen.append(outcome)
            assert len(seen) < 10, "the map does not end after the controller closed"

    # The three submitted items ran; the first refusal is the last outcome.
    assert seen[:3] == [Ok(0), Ok(2), Ok(4)]
    assert len(seen) == 4
    assert isinstance(seen[3], Err) and isinstance(seen[3].error, ControllerClosedError)
    await assert_nothing_left(controller, clock)
