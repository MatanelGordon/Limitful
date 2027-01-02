"""The throughput-group examples of the `DynamicGroupController` page, run as written.

The code is read from the page, so the two cannot drift apart. Time is a `ManualClock`.
"""

import asyncio
import functools
import re
import sys
import types
from pathlib import Path

import pytest

import limitful
from limitful.testing import ManualClock

PAGE = Path(__file__).parents[3] / "docs" / "python" / "v1" / "dynamic-group-controller.md"
BLOCKS: list[str] = re.findall(r"```python\n(.*?)```", PAGE.read_text("utf-8"), re.DOTALL)


@pytest.mark.parametrize(
    ("marker", "printed"),
    [
        ("def configure_key", "SKU-1\n"),
        ("def client_group", "True\n"),
        ("ENTERPRISE =", "[6, 6]\n400\n"),
        ("def test_only_groups_idle", ""),
    ],
    ids=["api-key", "client-ip", "per-customer", "testing"],
)
def test_page_example(
    marker: str, printed: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    (source,) = [block for block in BLOCKS if marker in block]
    # The page's own test makes its clock; the programs get one that never has to move.
    if marker != "def test_only_groups_idle":
        monkeypatch.setattr(
            limitful,
            "DynamicGroupController",
            functools.partial(limitful.DynamicGroupController, clock=ManualClock()),
        )
    page = types.ModuleType("dynamic_page_example")
    monkeypatch.setitem(sys.modules, page.__name__, page)

    exec(compile(source, f"{PAGE.name}: {marker}", "exec"), page.__dict__)  # our own page
    for key, value in list(page.__dict__.items()):
        if key.startswith("test_"):
            asyncio.run(value())

    assert capsys.readouterr().out == printed
