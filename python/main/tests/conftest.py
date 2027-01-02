"""Fixtures shared by every component's tests."""

import asyncio
import os
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio

from limitful.testing import EventRecorder, ManualClock


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Skip the tests that need a real Redis when no server is named.

    With `LIMITFUL_TEST_REDIS_URL` set they run, and fail if it cannot be reached.
    """
    if os.environ.get("LIMITFUL_TEST_REDIS_URL"):
        return
    skip = pytest.mark.skip(reason="set LIMITFUL_TEST_REDIS_URL to run the Redis tests")
    for item in items:
        if item.get_closest_marker("redis") is not None:
            item.add_marker(skip)


@pytest.fixture
def clock() -> ManualClock:
    """A clock that moves only when the test advances it."""
    return ManualClock()


@pytest.fixture
def recorder() -> EventRecorder:
    """A listener that keeps every event."""
    return EventRecorder()


@pytest_asyncio.fixture
async def loop_errors() -> AsyncIterator[list[dict[str, Any]]]:
    """Collect what the library hands to the loop's exception handler."""
    loop = asyncio.get_running_loop()
    seen: list[dict[str, Any]] = []
    previous = loop.get_exception_handler()
    loop.set_exception_handler(lambda _loop, context: seen.append(context))
    try:
        yield seen
    finally:
        loop.set_exception_handler(previous)
