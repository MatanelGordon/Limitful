"""What the leak tests share: a footprint, a census, and the "nothing is left" check.

Bytes are not compared: a count of objects is the same on every run.
"""

import asyncio
import contextvars
import gc
import types
import weakref
from collections import Counter
from collections.abc import Iterable

from limitful.testing import ManualClock, settle

# Two small ints of one value are one object, so equal states can differ by a few.
TOLERANCE = 30

_NOT_OWNED = (
    type,
    types.ModuleType,
    types.CodeType,
    asyncio.AbstractEventLoop,
    contextvars.Context,
)


def footprint(*roots: object) -> int:
    """How many objects the roots keep alive, not counting classes, modules or loops."""
    gc.collect()
    seen: set[int] = set()
    stack: list[object] = list(roots)
    while stack:
        item = stack.pop()
        if id(item) in seen or isinstance(item, _NOT_OWNED):
            continue
        seen.add(id(item))
        if isinstance(item, types.FunctionType):
            stack.extend(item.__closure__ or ())  # not its globals
        else:
            stack.extend(gc.get_referents(item))
    return len(seen)


def census() -> "Counter[str]":
    """The live objects of the library's and asyncio's own types."""
    gc.collect()
    found: Counter[str] = Counter()
    for item in gc.get_objects():
        kind = type(item)
        module = kind.__module__
        if module.startswith(("limitful", "_asyncio", "asyncio")) or kind.__name__ in (
            "coroutine",
            "Task",
            "Future",
        ):
            found[f"{module}.{kind.__qualname__}"] += 1
    return found


def grown(before: "Counter[str]", after: "Counter[str]") -> dict[str, int]:
    """The types with more live objects than before."""
    return {kind: count - before[kind] for kind, count in after.items() if count > before[kind]}


def alive(refs: "Iterable[weakref.ref[object]]") -> list[str]:
    """The types of the referenced objects that survived a full collection."""
    gc.collect()
    gc.collect()
    return [type(item).__name__ for ref in refs if (item := ref()) is not None]


async def assert_quiet(clock: ManualClock) -> None:
    """No task but this one and no timer of the clock is left."""
    await settle()
    gc.collect()
    await settle()
    leftover = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
    assert leftover == []
    assert clock.pending_timers == 0


class Payload:
    """A job argument a test can watch with a weak reference."""
