"""The adaptive capacity page's `RateController` examples, run as the page shows them.

Each block is read from the page and executed against the real package, so the
page and the code cannot drift apart.
"""

import asyncio
import re
import sys
import types
from pathlib import Path
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import RateController, adaptive_policy
from limitful.testing import ManualClock

PAGE = Path(__file__).parents[3] / "docs" / "python" / "v1" / "adaptive-capacity-policy.md"


def _block(marker: str) -> str:
    """The one Python block of the page that holds `marker`."""
    found = [
        block
        for block in re.findall(r"```python\n(.*?)```", PAGE.read_text(encoding="utf-8"), re.S)
        if marker in block
    ]
    assert len(found) == 1, marker
    return str(found[0])


def _load(source: str, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    module = types.ModuleType("page_example")
    monkeypatch.setitem(sys.modules, module.__name__, module)
    exec(compile(source, str(PAGE), "exec"), module.__dict__)  # our own page
    return module.__dict__


class _StatusError(Exception):
    def __init__(self, status: int) -> None:
        super().__init__(status)
        self.response = types.SimpleNamespace(status_code=status)


class _Response:
    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict[str, list[str]]:
        return {"hits": ["a", "b"]}


class _Client:
    async def __aenter__(self) -> "_Client":
        return self

    async def __aexit__(self, *error: object) -> None:
        return None

    async def get(self, url: str, **kwargs: object) -> _Response:
        return _Response()


def _fake_httpx(monkeypatch: pytest.MonkeyPatch) -> None:
    """`httpx` is not a dependency of the package, so the example gets a stand-in."""
    module = types.ModuleType("httpx")
    module.__dict__.update(HTTPStatusError=_StatusError, AsyncClient=_Client)
    monkeypatch.setitem(sys.modules, "httpx", module)


def test_the_back_off_recipe_runs_as_a_script(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _fake_httpx(monkeypatch)

    _load(_block("def back_off("), monkeypatch)

    assert capsys.readouterr().out == "2\n"


async def test_the_back_off_recipe_halves_on_429_and_recovers_by_one(
    clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    _fake_httpx(monkeypatch)
    source = _block("def back_off(").replace("asyncio.run(main())", "")
    page = _load(source, monkeypatch)
    policy = adaptive_policy(page["back_off"], initial=page["Backoff"](), evaluate_every=1.0)
    gate = asyncio.Event()

    async def limited() -> None:
        raise _StatusError(429)

    async with RateController(
        32, adaptive=policy, classify=page["classify"], clock=clock
    ) as search:
        held = asyncio.create_task(search.run(gate.wait))
        with pytest.raises(_StatusError):
            await search.run(limited)
        await clock.advance(1.0)
        assert search.snapshot().effective_concurrency == 16
        await clock.advance(9.0)
        assert search.snapshot().effective_concurrency == 16
        await clock.advance(1.0)  # the tenth calm sample
        assert search.snapshot().effective_concurrency == 17
        gate.set()
        await held


def test_the_warning_example(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    page = _load(_block("def build_search("), monkeypatch)

    async def build() -> int:
        async with page["build_search"]() as search:
            return int(search.snapshot().effective_concurrency)

    assert asyncio.run(build()) == 8
    assert capsys.readouterr().out.startswith("adaptive setup: nominal=12 is above the ceiling 8")


@pytest.mark.parametrize(
    "name",
    [
        "test_a_failing_policy_never_fails_jobs_or_jumps_upward",
        "test_an_out_of_range_proposal_is_clamped_on_the_interval",
    ],
)
async def test_the_tests_the_page_shows(name: str, monkeypatch: pytest.MonkeyPatch) -> None:
    page = _load(_block(f"def {name}("), monkeypatch)

    await page[name]()
