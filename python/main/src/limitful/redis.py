"""Limits shared across processes through Redis; install `limitful[redis]`.

Your application owns the Redis client. Nothing here closes it.
"""

try:
    from ._redis._redispy import RedisPyAdapter
except ModuleNotFoundError as error:
    if (error.name or "").split(".")[0] != "redis":
        raise
    raise ImportError("install limitful[redis]") from error

from ._redis._accurate import RedisSynchronization
from ._redis._adapter import RedisAdapter, RedisValue
from ._redis._healthcheck import RedisHealthcheck
from ._redis._loose import LooseRedisSynchronization
from ._redis._shares import Outage

__all__ = [
    "LooseRedisSynchronization",
    "Outage",
    "RedisAdapter",
    "RedisHealthcheck",
    "RedisPyAdapter",
    "RedisSynchronization",
    "RedisValue",
]
