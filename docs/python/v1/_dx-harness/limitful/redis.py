from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Literal, Protocol, overload

from redis.asyncio import Redis

from . import Clock
from ._resources import Provider, ProviderSnapshot, Resource

RedisValue = str | bytes | int | float
_Duration = float | timedelta


class RedisAdapter(Protocol):
    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        raise NotImplementedError

    async def server_time(self) -> float:
        raise NotImplementedError


class RedisPyAdapter:
    def __init__(self, client: Redis) -> None:
        raise NotImplementedError

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        raise NotImplementedError

    async def server_time(self) -> float:
        raise NotImplementedError


@dataclass(frozen=True, slots=True, kw_only=True)
class Outage:
    membership: Literal["frozen"] = "frozen"
    startup_local_share: int | None = None


class RedisHealthcheck(Resource):
    def __init__(
        self, adapter: RedisAdapter, /, *, key_prefix: str, heartbeat_every: _Duration,
        stale_after: _Duration, instance_id: str | None = None, backend_timeout: _Duration = 0.5,
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError

    def snapshot(self) -> ProviderSnapshot:
        raise NotImplementedError


class RedisSynchronization(Provider):
    @overload
    def __init__(self, adapter: RedisAdapter, /, *, key_prefix: str, heartbeat_every: _Duration,
                 stale_after: _Duration, instance_id: str | None = None,
                 backend_timeout: _Duration = 0.5, outage: Outage | None = None,
                 max_concurrent_calls: int = 32, clock: Clock | None = None) -> None: ...

    @overload
    def __init__(self, adapter: RedisAdapter, /, *, healthcheck: RedisHealthcheck,
                 backend_timeout: _Duration = 0.5, outage: Outage | None = None,
                 max_concurrent_calls: int = 32, clock: Clock | None = None) -> None: ...

    def __init__(self, adapter: RedisAdapter, /, **kwargs: object) -> None:
        raise NotImplementedError


class LooseRedisSynchronization(Provider):
    def __init__(self, *, healthcheck: RedisHealthcheck, resample_every: _Duration = 60.0,
                 backend_timeout: _Duration = 0.5, outage: Outage | None = None,
                 clock: Clock | None = None) -> None:
        raise NotImplementedError
