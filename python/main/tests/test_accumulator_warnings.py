"""Setups that run but make no sense warn at the line that built them."""

import warnings
from collections.abc import Sequence

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, make

from limitful import AsyncAccumulator, LimitfulWarning, WeightedAsyncAccumulator
from limitful.testing import ManualClock


async def echo(items: Sequence[str]) -> list[str | Exception]:
    return list(items)


def only(caught: list[warnings.WarningMessage]) -> str:
    """The one warning raised, which must point at this file."""
    (warning,) = caught
    assert warning.category is LimitfulWarning
    assert warning.filename == __file__
    return str(warning.message)


def test_a_queue_smaller_than_the_batch_warns_at_the_users_line() -> None:
    with pytest.warns(LimitfulWarning) as caught:
        AsyncAccumulator(echo, max_batch_size=4, accumulation_interval=1.0, max_queued=2)
    assert "raise max_queued to at least 4" in only(caught.list)


def test_the_default_queue_bound_warns_for_a_larger_batch() -> None:
    # A subscripted class adds a frame of `typing` between the caller and the constructor.
    with pytest.warns(LimitfulWarning) as caught:
        AsyncAccumulator[str, str](echo, max_batch_size=2000, accumulation_interval=1.0)
    assert "max_queued (1024)" in only(caught.list)
    assert "at least 2000" in only(caught.list)


def test_the_weighted_class_warns_about_its_size_bound_too() -> None:
    with pytest.warns(LimitfulWarning) as caught:
        WeightedAsyncAccumulator(
            echo,
            weight=len,
            max_batch_weight=10,
            over_max="reject",
            accumulation_interval=1.0,
            max_batch_size=4,
            max_queued=2,
        )
    assert "max_queued (2)" in only(caught.list)


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("wait", [0.5, 1.0])
def test_a_queue_wait_no_longer_than_the_window_warns(kind: Kind, wait: float) -> None:
    with pytest.warns(LimitfulWarning) as caught:
        make(kind, Batch(), clock=ManualClock(), interval=1.0, queue_wait_timeout=wait)
    (warning,) = caught.list
    assert "queue_wait_timeout" in str(warning.message)
    assert "accumulation_interval" in str(warning.message)


@pytest.mark.parametrize("kind", KINDS)
def test_a_sensible_setup_is_silent(kind: Kind) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        make(kind, Batch(), clock=ManualClock(), size=2, max_queued=2, queue_wait_timeout=1.001)


def test_a_weight_bound_alone_says_nothing_about_the_queue() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        WeightedAsyncAccumulator(
            echo,
            weight=len,
            max_batch_weight=5000,
            over_max="reject",
            accumulation_interval=1.0,
            max_queued=2,
        )
