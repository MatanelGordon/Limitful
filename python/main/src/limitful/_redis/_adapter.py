"""The two calls Limitful makes on Redis, so that any client can make them."""

from collections.abc import Sequence
from typing import Protocol

RedisValue = str | bytes | int | float


class RedisAdapter(Protocol):
    """A Redis client as Limitful sees it. The application owns the client."""

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        """Run a script by its SHA1, sending the source when the server lacks it."""
        ...

    async def server_time(self) -> float:
        """The Redis server's clock, in seconds."""
        ...
