"""`FakeRedisAdapter`: the Lua scripts' Python twins over dictionaries.

Each method below reads like its script in `_scripts`, and the tests against a
real server run both through the same calls. A key is a sorted set, member to
score, with an optional expiry, as in Redis.
"""

import asyncio
import math
from collections.abc import Callable, Sequence

from .._time import Clock
from ._adapter import RedisValue
from ._scripts import CLAIM, EXTEND, HEARTBEAT, LEAVE, RELEASE

# The fake server's clock starts far from any local clock, so that a test notices
# when one is compared with the other.
_EPOCH_MS = 1_700_000_000_000

_Handler = Callable[[Sequence[str], list[str]], object]


def _text(value: RedisValue) -> str:
    return value.decode() if isinstance(value, bytes) else str(value)


class FakeRedisAdapter:
    """An in-memory Redis for Limitful's scripts, on the clock you give it.

    `fail()` makes calls raise, `stall()` makes them hang, and `recover()` ends
    both.
    """

    def __init__(self, *, clock: Clock) -> None:
        self._clock = clock
        self._keys: dict[str, dict[str, float]] = {}
        self._expires: dict[str, int] = {}
        self._failing = False
        self._stalled: asyncio.Event | None = None
        self._scripts: dict[str, _Handler] = {
            HEARTBEAT.sha1: self._heartbeat,
            LEAVE.sha1: self._leave,
            CLAIM.sha1: self._claim,
            EXTEND.sha1: self._extend,
            RELEASE.sha1: self._release,
        }

    def stored_keys(self) -> list[str]:
        """The keys that exist now, sorted."""
        return sorted(key for key in list(self._keys) if self._live(key) is not None)

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        """Run the twin of one of Limitful's scripts."""
        # As redis-py does while it packs the command: strict UTF-8, before anything is sent.
        for value in (*keys, *args):
            if isinstance(value, str):
                value.encode()
        await self._reach()
        handler = self._scripts.get(sha1)
        if handler is None:
            raise RuntimeError("FakeRedisAdapter only runs Limitful's own scripts")
        return handler(keys, [_text(value) for value in args])

    async def server_time(self) -> float:
        """The fake server's clock, in seconds."""
        await self._reach()
        return self._now_ms() / 1000

    def fail(self) -> None:
        """Make every later call raise `ConnectionError`."""
        self._failing = True

    def stall(self) -> None:
        """Make every later call hang until `recover()`."""
        if self._stalled is None:
            self._stalled = asyncio.Event()

    def recover(self) -> None:
        """Answer again, and let stalled calls that still wait go through."""
        self._failing = False
        if self._stalled is not None:
            self._stalled.set()
            self._stalled = None

    async def _reach(self) -> None:
        if self._stalled is not None:
            await self._stalled.wait()
        if self._failing:
            raise ConnectionError("FakeRedisAdapter is failing")

    def _now_ms(self) -> int:
        return _EPOCH_MS + math.floor(self._clock.now() * 1000 + 1e-6)

    def _live(self, key: str) -> dict[str, float] | None:
        if self._expires.get(key, math.inf) <= self._now_ms():
            self._drop(key)
        return self._keys.get(key)

    def _entries(self, key: str) -> dict[str, float]:
        return dict(self._live(key) or {})

    def _drop(self, key: str) -> None:
        self._keys.pop(key, None)
        self._expires.pop(key, None)

    def _remove(self, key: str, members: Sequence[str]) -> int:
        entries = self._live(key)
        if entries is None:
            return 0
        removed = sum(entries.pop(member, None) is not None for member in members)
        if not entries:
            self._drop(key)
        return removed

    def _remove_up_to(self, key: str, score: float, *, inclusive: bool) -> list[str]:
        entries = self._live(key) or {}
        dead = sorted(
            (value, member)
            for member, value in entries.items()
            if value < score or (inclusive and value == score)
        )
        members = [member for _, member in dead]
        self._remove(key, members)
        return members

    def _hold(self, key: str, member: str, lease: int) -> None:
        self._live(key)
        self._keys.setdefault(key, {})[member] = self._now_ms() + lease
        if self._expires.get(key, 0) < self._now_ms() + lease:
            self._expires[key] = self._now_ms() + lease

    def _heartbeat(self, keys: Sequence[str], args: list[str]) -> object:
        key, instance, stale = keys[0], args[0], int(args[1])
        self._live(key)
        entries = self._keys.setdefault(key, {})
        known = int(instance in entries and entries[instance] >= self._now_ms() - stale)
        entries[instance] = self._now_ms()
        dead = self._remove_up_to(key, self._now_ms() - stale, inclusive=False)
        self._expires[key] = self._now_ms() + stale
        members = self._keys[key]
        rank = sum(member < instance for member in members)
        return [len(members), rank, known, *(member.encode() for member in dead)]

    def _leave(self, keys: Sequence[str], args: list[str]) -> object:
        return self._remove(keys[0], args[:1])

    def _claim(self, keys: Sequence[str], args: list[str]) -> object:
        lease, member = int(args[0]), args[1]
        for key in keys:
            self._remove_up_to(key, self._now_ms(), inclusive=True)
        if member not in (self._live(keys[0]) or {}):
            for index, key in enumerate(keys):
                limit = int(args[index + 2])
                if limit >= 0 and len(self._live(key) or {}) >= limit:
                    return 0
        for key in keys:
            self._hold(key, member, lease)
        return 1

    def _extend(self, keys: Sequence[str], args: list[str]) -> object:
        lease = int(args[0])
        for key in keys:
            self._remove_up_to(key, self._now_ms(), inclusive=True)
            for member in args[1:]:
                self._hold(key, member, lease)
        return len(args) - 1

    def _release(self, keys: Sequence[str], args: list[str]) -> object:
        return sum(self._remove(key, args) for key in keys)
