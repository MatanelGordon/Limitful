# pyright: reportUnnecessaryTypeIgnoreComment=true
"""What mypy and pyright see. The `ignore` comments assert that a line is an error:
both checkers report an ignore that silences nothing."""

from collections.abc import Coroutine
from datetime import timedelta
from typing import Any, assert_type

import pytest

import limitful
from limitful import RetryContext, RetryPolicy


def backoff(context: RetryContext) -> timedelta:
    return timedelta(seconds=context.attempt)


def test_delay_and_backoff_together_are_a_type_error() -> None:
    assert_type(limitful.retry(delay=1.0), RetryPolicy)
    assert_type(limitful.retry(backoff=backoff), RetryPolicy)
    with pytest.raises(ValueError, match="backoff"):
        limitful.retry(delay=1.0, backoff=backoff)  # type: ignore[call-overload]


async def test_a_decorated_function_keeps_its_signature() -> None:
    @limitful.retry(attempts=1)
    async def price(symbol: str, *, scale: int = 2) -> float:
        return float(len(symbol) * scale)

    pending = price("ACME", scale=1)
    assert await assert_type(pending, Coroutine[Any, Any, float]) == 4.0
    with pytest.raises(limitful.RetryExhaustedError):
        await price(3)  # type: ignore[arg-type]
    with pytest.raises(limitful.RetryExhaustedError):
        await price("A", depth=1)  # type: ignore[call-arg]


async def test_run_checks_the_arguments_and_keeps_the_result() -> None:
    async def double(value: int) -> int:
        return value * 2

    policy = limitful.retry(attempts=1)

    assert_type(await policy.run(double, 2), int)
    with pytest.raises(limitful.RetryExhaustedError):
        await policy.run(double, None)  # type: ignore[arg-type]
