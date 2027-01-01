from collections.abc import Sequence
from typing import TypeVar

from . import Clock, LimitfulEvent
from .redis import RedisValue

E = TypeVar("E", bound=LimitfulEvent)


class ManualClock:
    """Time that moves only when a test calls `advance` (PY-024)."""

    def __init__(self, start: float = 0.0) -> None:
        raise NotImplementedError

    async def advance(self, seconds: float) -> None:
        """Settle, then step to each due deadline in order (settling after each), then to the target."""
        raise NotImplementedError

    @property
    def pending_timers(self) -> int:
        """Sleepers not yet woken, for asserting that nothing left a timer armed."""
        raise NotImplementedError

    def now(self) -> float:
        raise NotImplementedError

    async def sleep_until(self, deadline: float, /) -> None:
        raise NotImplementedError


async def settle() -> None:
    """Run every ready task and callback until the loop is idle; never moves time."""
    raise NotImplementedError


class EventRecorder:
    def __init__(self) -> None:
        raise NotImplementedError

    @property
    def events(self) -> list[LimitfulEvent]:
        raise NotImplementedError

    def __call__(self, event: LimitfulEvent) -> None:
        raise NotImplementedError

    def of_type(self, kind: type[E]) -> list[E]:
        raise NotImplementedError


class FakeRedisAdapter:
    def __init__(self, *, clock: Clock) -> None:
        raise NotImplementedError

    def stored_keys(self) -> list[str]:
        raise NotImplementedError

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        raise NotImplementedError

    async def server_time(self) -> float:
        raise NotImplementedError

    def fail(self) -> None:
        raise NotImplementedError

    def stall(self) -> None:
        raise NotImplementedError

    def recover(self) -> None:
        raise NotImplementedError
