"""Every example of `docs/python/v1/probe.md`, run against the real package.

The page is the source: its code blocks are executed as written. Only what lies
outside Limitful is replaced, the HTTP client and the web framework (neither is
installed), and time, which is a `ManualClock`.
"""

import asyncio
import re
import sys
from collections.abc import Callable
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

import limitful._resource
from limitful.testing import ManualClock, settle

PAGE = Path(__file__).parents[3] / "docs" / "python" / "v1" / "probe.md"
BLOCKS: list[str] = re.findall(r"^```python\n(.*?)^```", PAGE.read_text("utf-8"), re.M | re.S)
EXAMPLES = 9


class HTTPError(Exception):
    pass


class Reply:
    def __init__(self, status_code: int = 200, body: object = None, **headers: str) -> None:
        self.status_code = status_code
        self.headers = {name.replace("_", "-"): value for name, value in headers.items()}
        self._body = body

    @property
    def is_success(self) -> bool:
        return 200 <= self.status_code < 300

    def json(self) -> object:
        return self._body

    def raise_for_status(self) -> None:
        if not self.is_success:
            raise HTTPError(f"status {self.status_code}")


class Server:
    """What the fake HTTP client talks to: a test says how it answers."""

    def __init__(self) -> None:
        self.answer: Callable[[str], Reply] = lambda url: Reply()
        self.requests: list[str] = []
        self.open_clients = 0


def fake_httpx(server: Server) -> ModuleType:
    class AsyncClient:
        def __init__(self, **options: object) -> None:
            pass

        async def __aenter__(self) -> "AsyncClient":
            server.open_clients += 1
            return self

        async def __aexit__(self, *error: object) -> None:
            server.open_clients -= 1

        async def get(self, url: str) -> Reply:
            await asyncio.sleep(0)
            server.requests.append(url)
            return server.answer(url)

        head = get

    module = ModuleType("httpx")
    vars(module).update(AsyncClient=AsyncClient, HTTPError=HTTPError)
    return module


class FastAPI:
    def __init__(self, *, lifespan: Callable[["FastAPI"], Any]) -> None:
        self.lifespan = lifespan
        self.state = SimpleNamespace()

    def get(self, path: str) -> Callable[[Any], Any]:
        return lambda endpoint: endpoint


def fake_fastapi() -> ModuleType:
    module = ModuleType("fastapi")
    vars(module).update(FastAPI=FastAPI, Request=SimpleNamespace, Response=Reply)
    return module


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    server = Server()
    monkeypatch.setitem(sys.modules, "httpx", fake_httpx(server))
    monkeypatch.setitem(sys.modules, "fastapi", fake_fastapi())
    return server


@pytest.fixture(autouse=True)
def page_clock(monkeypatch: pytest.MonkeyPatch, clock: ManualClock) -> None:
    """The examples name no clock, so the default one becomes the manual one."""
    monkeypatch.setattr(
        limitful._resource, "resolve_clock", lambda given: clock if given is None else given
    )


def load(marker: str) -> dict[str, Any]:
    """Execute the one block that contains `marker`, without running its `main`."""
    (block,) = [block for block in BLOCKS if marker in block]
    namespace: dict[str, Any] = {"__name__": "probe_page"}
    exec(compile(block.replace("asyncio.run(main())\n", ""), str(PAGE), "exec"), namespace)
    return namespace


def test_the_page_has_the_examples_these_tests_run() -> None:
    assert len(BLOCKS) == EXAMPLES


async def test_quick_start(server: Server, capsys: pytest.CaptureFixture[str]) -> None:
    await load("payments_healthy")["main"]()

    assert capsys.readouterr().out == "payments healthy: True\n"
    assert server.open_clients == 0


async def test_readiness_endpoint(server: Server, clock: ManualClock) -> None:
    page = load("database_ok")
    app, ready = page["app"], page["ready"]
    request = SimpleNamespace(app=app)

    async with app.lifespan(app):
        await settle()
        assert (await ready(request)).status_code == 200

        def down(url: str) -> Reply:
            raise HTTPError("unreachable")

        server.answer = down
        await clock.advance(19.999)
        assert (await ready(request)).status_code == 200  # brief blips are tolerated
        await clock.advance(0.001)
        assert (await ready(request)).status_code == 503

    assert server.open_clients == 0


async def test_one_scheduler_for_many_probes(
    server: Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.answer = lambda url: Reply(body={"status": "ok"})

    await load("status_reader")["main"]()

    assert capsys.readouterr().out == "eu-west ok\nus-east ok\nap-south ok\n"
    assert server.open_clients == 0


async def test_remaining_quota(server: Server, capsys: pytest.CaptureFixture[str]) -> None:
    server.answer = lambda url: Reply(X_RateLimit_Remaining="17")

    await load("remaining_quota")["main"]()

    assert capsys.readouterr().out == "remaining: 17\n"


@pytest.mark.parametrize(
    ("status", "lines"),
    [
        (200, ["0 None", "{'dark-mode': True}"]),
        (
            500,
            [
                "refresh failed: status 500",
                "1 HTTPError('status 500')",
                "no flags yet: use defaults",
            ],
        ),
    ],
    ids=["up", "down"],
)
async def test_errors_and_outcomes(
    status: int, lines: list[str], server: Server, capsys: pytest.CaptureFixture[str]
) -> None:
    server.answer = lambda url: Reply(status, {"dark-mode": True})

    await load("feature_flags")["main"]()

    assert capsys.readouterr().out.splitlines() == lines


async def test_refresh_timeout(clock: ManualClock, capsys: pytest.CaptureFixture[str]) -> None:
    main = asyncio.create_task(load("slow_read")["main"]())

    await clock.advance(0.499)
    assert not main.done()
    await clock.advance(0.001)
    await main

    out = capsys.readouterr().out
    assert out == "read exceeded refresh_timeout; last good value kept: None\n"


async def test_composition(capsys: pytest.CaptureFixture[str]) -> None:
    await load("cpu_pressure")["main"]()

    assert capsys.readouterr().out == "1\n"


async def test_observability(capsys: pytest.CaptureFixture[str]) -> None:
    await load("export_counts")["main"]()

    first, second = capsys.readouterr().out.splitlines()
    assert first == "generation 1 in 0.000s"
    assert second == (
        "queue-depth {'has_value': 1.0, 'fresh': 1.0, 'consecutive_failures': 0.0, "
        "'refreshing': 0.0, 'age_seconds': 0.0, 'generation': 1.0}"
    )


async def test_the_testing_example() -> None:
    await load("test_failure_keeps")["test_failure_keeps_the_last_good_value_until_it_goes_stale"]()
