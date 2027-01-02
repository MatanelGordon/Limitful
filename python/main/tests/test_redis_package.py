"""The Redis extra as a package: what imports redis-py, and the redis-py adapter."""

import ast
import inspect
import subprocess
import sys
import textwrap
from pathlib import Path
from typing import Any, cast

import pytest
from redis.exceptions import NoScriptError

import limitful
import limitful.redis
from limitful.redis import RedisAdapter, RedisPyAdapter
from limitful.testing import FakeRedisAdapter, ManualClock

_PACKAGE = Path(limitful.__file__).parent


def run_python(source: str) -> str:
    """Run `source` in a new interpreter that sees this package, and return its output."""
    script = f"import sys\nsys.path.insert(0, {str(_PACKAGE.parent)!r})\n"
    script += textwrap.dedent(source)
    done = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr
    return done.stdout.strip()


def test_importing_limitful_does_not_import_redis() -> None:
    output = run_python(
        """
        import limitful, limitful.testing
        print(sorted(name for name in sys.modules if name.split(".")[0] == "redis"))
        """
    )

    assert output == "[]"


def test_without_the_extra_the_import_says_what_to_install() -> None:
    output = run_python(
        """
        sys.modules["redis"] = None
        try:
            import limitful.redis
        except ImportError as error:
            print(error)
        """
    )

    assert output == "install limitful[redis]"


def test_the_fake_adapter_needs_no_redis_client() -> None:
    output = run_python(
        """
        sys.modules["redis"] = None
        from limitful.testing import FakeRedisAdapter, ManualClock
        print(FakeRedisAdapter(clock=ManualClock()).stored_keys())
        """
    )

    assert output == "[]"


def test_only_the_redis_py_adapter_imports_redis_py() -> None:
    importers: list[str] = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if isinstance(node, ast.Import):
                names = [alias.name for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module or ""]
            else:
                continue
            if any(name.split(".")[0] == "redis" for name in names):
                importers.append(path.name)

    assert set(importers) == {"_redispy.py"}


def test_every_public_name_is_listed_and_documented() -> None:
    assert list(limitful.redis.__all__) == sorted(limitful.redis.__all__)
    assert set(limitful.redis.__all__) == {
        "LooseRedisSynchronization",
        "Outage",
        "RedisAdapter",
        "RedisHealthcheck",
        "RedisPyAdapter",
        "RedisSynchronization",
        "RedisValue",
    }
    for name in limitful.redis.__all__:
        value = getattr(limitful.redis, name)
        if inspect.isclass(value):
            assert (value.__doc__ or "").strip(), name


class Client:
    """The three calls `RedisPyAdapter` makes on `redis.asyncio.Redis`."""

    def __init__(self, *, loaded: bool) -> None:
        self.loaded = loaded
        self.calls: list[tuple[Any, ...]] = []

    async def evalsha(self, sha1: str, numkeys: int, *rest: object) -> object:
        self.calls.append(("evalsha", sha1, numkeys, *rest))
        if not self.loaded:
            raise NoScriptError("NOSCRIPT")
        return 1

    async def eval(self, script: str, numkeys: int, *rest: object) -> object:
        self.calls.append(("eval", script, numkeys, *rest))
        self.loaded = True
        return 2

    async def time(self) -> tuple[int, int]:
        return 1_700_000_000, 250_000


async def test_the_adapter_sends_the_source_only_when_the_server_lacks_it() -> None:
    client = Client(loaded=False)
    adapter = RedisPyAdapter(cast(Any, client))

    assert await adapter.evalsha_or_eval("src", "sha", ["k"], ["a", 2]) == 2
    assert await adapter.evalsha_or_eval("src", "sha", ["k"], ["a", 2]) == 1
    assert client.calls == [
        ("evalsha", "sha", 1, "k", "a", 2),
        ("eval", "src", 1, "k", "a", 2),
        ("evalsha", "sha", 1, "k", "a", 2),
    ]


async def test_the_adapter_reads_server_time_in_seconds() -> None:
    adapter = RedisPyAdapter(cast(Any, Client(loaded=True)))

    assert await adapter.server_time() == 1_700_000_000.25


# The fake is a structural `RedisAdapter`, like any other client.
def test_the_fake_and_the_redis_py_adapter_are_adapters() -> None:
    adapters: list[RedisAdapter] = [
        FakeRedisAdapter(clock=ManualClock()),
        RedisPyAdapter(cast(Any, Client(loaded=True))),
    ]

    assert len(adapters) == 2


async def test_the_fake_can_fail_stall_and_recover(clock: ManualClock) -> None:
    fake = FakeRedisAdapter(clock=clock)
    fake.fail()
    with pytest.raises(ConnectionError):
        await fake.server_time()
    fake.recover()
    assert await fake.server_time() == 1_700_000_000.0

    with pytest.raises(RuntimeError, match="Limitful"):
        await fake.evalsha_or_eval("return 1", "0" * 40, [], [])
