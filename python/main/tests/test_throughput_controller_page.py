"""Every example of the `ThroughputController` page, run as written against the real package.

The code is read from the page, so the two cannot drift apart. Only the outside world is
replaced: `httpx` (not a dependency) answers from memory, and time is a `ManualClock` that
is advanced only when nothing else can run.
"""

import asyncio
import builtins
import functools
import re
import sys
import types
from collections.abc import Coroutine
from pathlib import Path
from typing import Any

import pytest

import limitful
from limitful.testing import ManualClock, settle

PAGE = Path(__file__).parents[3] / "docs" / "python" / "v1" / "throughput-controller.md"
BLOCKS: list[str] = re.findall(r"```python\n(.*?)```", PAGE.read_text("utf-8"), re.DOTALL)

# What each example prints, in the order the page shows them.
PRINTS = {
    "quick start": "",
    "token budget": "['done', 'done']\n",
    "smooth burst": "",
    "daily quota": "{'name': 'Ada', 'text': 'done'}\nthis second: 49 today: 99999\n",
    "come back later": "(200, {'X-Results': '1'})\n",
    "change the rate": "now at generation 1\n",
    "errors": "ok\nbad cost: cost must be at least 1, got 0\n",
    "cancellation": "1\n",
    "composition": "Ada\n",
    "observability": (
        "spent 1, 4 left in this window\n"
        "spent 1, 3 left in this window\n"
        "spent 1, 2 left in this window\n"
        "SlidingWindow() 2 0.0 0\n"
    ),
    "testing": "",
}


class _Response:
    def json(self) -> dict[str, object]:
        return {"name": "Ada", "text": "done"}

    def raise_for_status(self) -> None:
        return None


class _Client:
    def __init__(self, **_: object) -> None:
        pass

    async def __aenter__(self) -> "_Client":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def get(self, url: str, **_: object) -> _Response:
        return _Response()

    async def post(self, url: str, **_: object) -> _Response:
        return _Response()

    async def put(self, url: str, **_: object) -> _Response:
        return _Response()


def _module(name: str, **members: object) -> types.ModuleType:
    module = types.ModuleType(name)
    module.__dict__.update(members)
    return module


def _asyncio_on(clock: ManualClock) -> types.ModuleType:
    """`asyncio` as the page imports it: its sleeps and its `run` use the manual clock."""

    async def sleep(delay: float) -> None:
        if delay > 0:
            await clock.sleep_until(clock.now() + delay)
        else:
            await asyncio.sleep(0)

    def run(main: "Coroutine[Any, Any, object]") -> object:
        async def drive() -> object:
            task = asyncio.create_task(main)
            for _ in range(1_000):
                await settle()
                if task.done():
                    return task.result()
                await clock.advance(0.01)
            task.cancel()
            raise AssertionError("the example did not finish within 10 manual seconds")

        return asyncio.run(drive())

    members = {key: value for key, value in vars(asyncio).items() if not key.startswith("__")}
    return _module("asyncio", **{**members, "sleep": sleep, "run": run})


def test_every_example_of_the_page_is_listed_here() -> None:
    assert len(BLOCKS) == len(PRINTS)


@pytest.mark.parametrize(("index", "name"), list(enumerate(PRINTS)), ids=list(PRINTS))
def test_page_example(
    index: int, name: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    clock = ManualClock()
    for resource in ("ThroughputController", "RateController"):
        monkeypatch.setattr(
            limitful, resource, functools.partial(getattr(limitful, resource), clock=clock)
        )
    fakes = {
        "asyncio": _asyncio_on(clock),
        "httpx": _module("httpx", AsyncClient=_Client, TransportError=type("T", (Exception,), {})),
    }
    real_import = builtins.__import__

    def import_for_page(module: str, *args: Any, **kwargs: Any) -> types.ModuleType:
        return fakes.get(module) or real_import(module, *args, **kwargs)

    page = types.ModuleType("throughput_page_example")
    page.__dict__["__builtins__"] = {**vars(builtins), "__import__": import_for_page}
    monkeypatch.setitem(sys.modules, page.__name__, page)

    exec(compile(BLOCKS[index], f"{PAGE.name}: {name}", "exec"), page.__dict__)  # our own page
    for key, value in list(page.__dict__.items()):
        if key.startswith("test_"):
            asyncio.run(value())

    assert capsys.readouterr().out == PRINTS[name]
