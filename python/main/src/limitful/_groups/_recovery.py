"""How long a throughput group's spend outlives its last start.

Eviction drops that spend, so a group evicted earlier would hand its key a fresh
allowance.
"""

from .._options import RefillQuota, ResetQuota, TokenBucket
from .._time import duration_seconds, optional_seconds
from ._config import GroupConfig


def starts_full(config: GroupConfig) -> bool:
    """Whether a new group has all it can hold, so an unused one has nothing to recover.

    A token bucket or a refill quota may be told to start below its capacity.
    """
    strategy, quota = config.strategy, config.quota
    if (
        isinstance(strategy, TokenBucket)
        and strategy.initial_tokens is not None
        and strategy.initial_tokens < strategy.capacity
    ):
        return False
    return not (isinstance(quota, RefillQuota) and quota.initial_credits < quota.capacity)


def recovery_seconds(config: GroupConfig) -> float:
    """Seconds until a group spent to nothing is as good as a new one; 0 for a rate group.

    The longest of what its limits take: a window its period, a token bucket the
    refill of its whole capacity, spacing its gap, a quota the refill of its
    capacity or one reset. At the configured rate a smooth gap is never longer than
    the pace's own time. With `adaptive=`, a bucket is counted at the slowest rate
    it can adapt to, one credit per period. A window is over after its period at any
    rate, but a smooth gap there can reach `limit` periods.
    """
    if config.per is None:
        return 0.0
    pace = duration_seconds(config.per, "per")
    if isinstance(config.strategy, TokenBucket):
        slowest = config.limit if config.adaptive is None else 1
        pace = pace * config.strategy.capacity / slowest
    elif config.smooth and config.adaptive is not None:
        pace = pace * config.limit
    spacing = optional_seconds(config.minimum_start_spacing, "minimum_start_spacing")
    quota = config.quota
    stored = 0.0
    if isinstance(quota, RefillQuota):
        refills = -(-quota.capacity // quota.credits)
        stored = refills * duration_seconds(quota.every, "RefillQuota.every")
    elif isinstance(quota, ResetQuota):
        stored = duration_seconds(quota.every, "ResetQuota.every")
    return max(pace, spacing or 0.0, stored)
