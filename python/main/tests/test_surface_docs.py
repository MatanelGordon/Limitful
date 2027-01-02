"""The guide's examples of `wrap`, `slot`, `map`, de-duplication and coalescing, run as written.

The programs are read from the pages. `httpx` is replaced by an in-memory stand-in,
and a `ThroughputController`, which an example only uses to hold a limit, by a
`RateController`.
"""

import re
import sys
import types
from pathlib import Path

import pytest

PAGES = Path(__file__).parents[3] / "docs" / "python" / "v1"


class _Response:
    def __init__(self, url: str) -> None:
        self.url = url
        self.content = b"bytes"

    def raise_for_status(self) -> None:
        if "bad" in self.url:
            raise OSError(f"the server refused {self.url}")

    def json(self) -> object:
        if self.url.endswith("/inventory"):
            return [{"sku": "a"}, {"sku": "b"}]
        return {"title": "Chair", "available": 3, "status": "moving", "id": "shp-9", "minutes": 12}


class _Client:
    def __init__(self, **_options: object) -> None:
        pass

    async def __aenter__(self) -> "_Client":
        return self

    async def __aexit__(self, *_exit: object) -> None:
        pass

    async def get(self, url: str, **_options: object) -> _Response:
        return _Response(url)

    async def post(self, url: str, **_options: object) -> _Response:
        return _Response(url)

    async def put(self, url: str, **_options: object) -> _Response:
        return _Response(url)

    async def delete(self, url: str, **_options: object) -> _Response:
        return _Response(url)


class _TransportError(Exception):
    pass


def _program(page: str, marker: str, without: str = "") -> str:
    """The one Python block of `page` that holds `marker` (and not `without`)."""
    text = (PAGES / page).read_text(encoding="utf-8")
    blocks = re.findall(r"^```python\n(.*?)^```$", text, flags=re.MULTILINE | re.DOTALL)
    (found,) = [b for b in blocks if marker in b and not (without and without in b)]
    return str(found)


def _rewrite(source: str, pattern: str, replacement: str) -> str:
    changed, count = re.subn(pattern, replacement, source)
    assert count == 1, f"the page no longer has {pattern!r}"
    return changed


def _run(
    source: str, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> list[str]:
    httpx = types.ModuleType("httpx")
    httpx.__dict__.update(AsyncClient=_Client, TransportError=_TransportError)
    monkeypatch.setitem(sys.modules, "httpx", httpx)
    module = types.ModuleType("guide_example")
    monkeypatch.setitem(sys.modules, module.__name__, module)
    exec(compile(source, "guide_example", "exec"), module.__dict__)
    return capsys.readouterr().out.splitlines()


@pytest.mark.parametrize(
    ("page", "marker", "printed"),
    [
        ("controller.md", "class Catalog", ["Chair 3"]),
        ("controller.md", '"export-csv"', ["10"]),
        ("controller.md", "def sync_inventory", ["[2, 2]"]),
        (
            "controller.md",
            "class Invoice",
            ["duplicate of a queued job: ('c-1', 'r-9')", "inv-r-9"],
        ),
        ("controller.md", "def load_settings", ["20 callers; 19 attached to the first call's job"]),
        (
            "rate-controller.md",
            "class CarrierClient",
            ["Shipment(id='shp-9', status='booked') 100 0"],
        ),
    ],
    ids=["wrap", "wrap-decorator", "slot", "deduplicate_by", "share_job_by", "shared-limit"],
)
def test_the_example_prints_what_the_page_says(
    page: str,
    marker: str,
    printed: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    assert _run(_program(page, marker), monkeypatch, capsys) == printed


def _uploads(directory: Path, *names: str) -> None:
    (directory / "uploads").mkdir()
    for name in names:
        (directory / "uploads" / name).write_bytes(b"x")


def test_the_map_example_uploads_in_input_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _uploads(tmp_path, "a.jpg", "b.jpg", "c.jpg")
    monkeypatch.chdir(tmp_path)
    source = _program("controller.md", "uploads.map(upload", without="capture=True")

    printed = _run(source, monkeypatch, capsys)

    assert printed == ["uploaded a.jpg", "uploaded b.jpg", "uploaded c.jpg"]


def test_the_capture_map_example_goes_on_past_a_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _uploads(tmp_path, "a.jpg", "bad.jpg", "c.jpg")
    monkeypatch.chdir(tmp_path)
    source = _program("controller.md", "storage_api.map(upload")
    source = _rewrite(source, r"ThroughputController, TokenBucket", "RateController")
    source = _rewrite(
        source, r"ThroughputController\(\n[^\n]*\n    \)", "RateController(8, max_queued=64)"
    )

    printed = _run(source, monkeypatch, capsys)

    assert [line.split(":")[0] for line in printed] == [
        "uploaded a.jpg",
        "failed",
        "uploaded c.jpg",
    ]


def test_the_composition_example_stacks_the_wrappers(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    source = _program("rate-controller.md", "@per_second.wrap")
    source = _rewrite(source, r"SlidingWindow, ThroughputController, ", "")
    source = _rewrite(
        source,
        r"ThroughputController\(50, 1\.0[^\n]*\) as per_second",
        "RateController(50) as per_second",
    )

    assert _run(source, monkeypatch, capsys) == ["12.0"]
