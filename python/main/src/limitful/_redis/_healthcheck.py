"""`RedisHealthcheck`: one per process, shared by its synchronizers (D-205)."""

import uuid
from datetime import timedelta

from .._resource import CloseMode, Resource
from .._synchronization import ProviderSnapshot
from .._time import Clock, duration_seconds
from ._adapter import RedisAdapter
from ._backend import Backend
from ._membership import Membership


def _require_utf8(value: str, name: str) -> None:
    try:
        value.encode()
    except UnicodeEncodeError:
        raise ValueError(f"{name} must be valid UTF-8, got {value!r}") from None


def _require_prefix(key_prefix: object) -> str:
    if not isinstance(key_prefix, str):
        raise TypeError(f"key_prefix must be a string, got {type(key_prefix).__name__}")
    # A brace would change which part of a key Redis Cluster hashes.
    if not key_prefix or "{" in key_prefix or "}" in key_prefix:
        raise ValueError(f"key_prefix must be non-empty and without braces, got {key_prefix!r}")
    # Its members key would be the claims key of the scope "members" of the prefix before.
    if key_prefix.endswith(":claims"):
        raise ValueError(f"key_prefix must not end with ':claims', got {key_prefix!r}")
    _require_utf8(key_prefix, "key_prefix")
    return key_prefix


def _require_instance_id(instance_id: object) -> str:
    if instance_id is None:
        # Never a host name or process id: both are reused after a restart.
        return uuid.uuid4().hex
    if not isinstance(instance_id, str):
        raise TypeError(f"instance_id must be a string, got {type(instance_id).__name__}")
    if not instance_id:
        raise ValueError("instance_id must not be empty")
    _require_utf8(instance_id, "instance_id")
    return instance_id


class RedisHealthcheck(Resource):
    """Heartbeats this process into one sorted set and removes peers that went quiet.

    It starts when it is entered or first used by a synchronizer, and removes
    itself when closed.
    """

    def __init__(
        self,
        adapter: RedisAdapter,
        /,
        *,
        key_prefix: str,
        heartbeat_every: float | timedelta,
        stale_after: float | timedelta,
        instance_id: str | None = None,
        backend_timeout: float | timedelta = 0.5,
        clock: Clock | None = None,
    ) -> None:
        super().__init__(kind="redis-healthcheck", clock=clock)
        prefix = _require_prefix(key_prefix)
        every = duration_seconds(heartbeat_every, "heartbeat_every")
        stale = duration_seconds(stale_after, "stale_after")
        timeout = duration_seconds(backend_timeout, "backend_timeout")
        # One lost heartbeat must not end the leases of what is running.
        minimum = 2 * every + timeout
        if stale < minimum:
            raise ValueError(
                f"stale_after ({stale:g}) must be at least {minimum:g} "
                "(2 x heartbeat_every + backend_timeout)"
            )
        self._membership = Membership(
            backend=Backend(adapter, timeout=timeout, clock=self._clock),
            key_prefix=prefix,
            instance_id=_require_instance_id(instance_id),
            heartbeat_every=every,
            stale_after=stale,
            clock=self._clock,
            source=self.name,
            hub=self._hub,
        )

    def snapshot(self) -> ProviderSnapshot:
        """Redis health and the last known live count; it has no scopes of its own."""
        count, _ = self._membership.view()
        return ProviderSnapshot("loose", self._membership.health, count or 1, ())

    async def _on_enter(self) -> None:
        await self._membership.ready()

    def _begin_close(self, mode: CloseMode) -> None:
        self._membership.halt()

    def _escalate_close(self) -> None:
        pass  # there is only the goodbye, which both modes send

    async def _wait_closed(self) -> None:
        await self._membership.leave()


def bind_loop_of(healthcheck: RedisHealthcheck) -> None:
    """Refuse a synchronizer on another event loop than its healthcheck."""
    healthcheck._bind_loop()  # pyright: ignore[reportPrivateUsage]  # the package's own seam


def membership_of(healthcheck: object) -> Membership:
    """For the synchronizers of this package."""
    if not isinstance(healthcheck, RedisHealthcheck):
        raise TypeError(f"healthcheck must be a RedisHealthcheck, got {type(healthcheck).__name__}")
    return healthcheck._membership  # pyright: ignore[reportPrivateUsage]  # the package's own seam
