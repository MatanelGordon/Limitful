"""The adapter for redis-py. This is the only module that imports redis-py."""

from collections.abc import Awaitable, Sequence
from typing import cast

from redis.asyncio import Redis
from redis.exceptions import NoScriptError

from ._adapter import RedisValue


class RedisPyAdapter:
    """Runs Limitful's scripts on an application's `redis.asyncio.Redis`, which stays open."""

    def __init__(self, client: Redis) -> None:
        self._client = client

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        """`EVALSHA`, and `EVAL` once when the server does not have the script."""
        try:
            return await cast(
                "Awaitable[object]", self._client.evalsha(sha1, len(keys), *keys, *args)
            )
        except NoScriptError:
            return await cast(
                "Awaitable[object]", self._client.eval(script, len(keys), *keys, *args)
            )

    async def server_time(self) -> float:
        """The Redis server's clock, in seconds."""
        # redis-py leaves the keyword arguments of `time` untyped.
        seconds, microseconds = await self._client.time()  # pyright: ignore[reportUnknownMemberType]  # see above
        return seconds + microseconds / 1_000_000
