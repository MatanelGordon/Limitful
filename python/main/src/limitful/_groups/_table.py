"""The live groups of a dynamic controller: creation, the key limit, idle eviction.

The table holds no timers, tasks or locks. Every method is synchronous, so one
call cannot be interleaved with another from a different task; the only code
that can run in the middle of one is the caller's own (`configure_group`,
listeners, the submission), and the table is consistent when it does.
"""

import inspect
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Generic, Literal, Protocol, TypeVar, cast

from .._errors import ControllerClosedError, GroupCapacityReachedError, GroupResolutionError
from .._events import (
    EventHub,
    GroupCapacityReached,
    GroupCreated,
    GroupEvicted,
    LimitfulEvent,
)
from .._options import require_int
from .._time import duration_seconds
from ._config import GroupConfig

# The clocks and the timers count a deadline this close as reached.
_NOISE = 1e-9


class GroupChild(Protocol):
    """What the table needs from a group's child."""

    @property
    def idle(self) -> bool:
        """Nothing is waiting for the queue, queued, reserved or running."""
        ...

    def close(self) -> None:
        """Release an idle child. Called once; it must not raise."""
        ...


C = TypeVar("C", bound=GroupChild)
R = TypeVar("R")


@dataclass(frozen=True, slots=True)
class DynamicSnapshot:
    """The aggregate counts of a dynamic controller at one moment."""

    active_groups: int
    rate_groups: int
    throughput_groups: int
    high_water_mark: int
    evictions: int
    refusals: int
    aggregate_exposure: int | Literal["unbounded"]


@dataclass(slots=True)
class _Entry(Generic[C]):
    child: C
    config: GroupConfig
    holds: int = 0  # submissions in progress; a held group is never evicted
    idle_since: float = 0.0  # meaningful only while the key is in the idle order


class GroupTable(Generic[C]):
    """Create one child per key on first use, cap their number, and evict idle ones."""

    def __init__(
        self,
        *,
        configure_group: Callable[[str], GroupConfig],
        create_child: Callable[[str, GroupConfig], C],
        idle_time_to_live: float | timedelta,
        max_active_groups: int,
        source: str,
        hub: EventHub,
    ) -> None:
        if not callable(configure_group):
            raise TypeError(
                f"configure_group must be a function, got {type(configure_group).__name__}"
            )
        if inspect.iscoroutinefunction(configure_group):
            raise TypeError("configure_group must be a synchronous function; cache what it reads")
        self._configure_group = configure_group
        self._create_child = create_child
        self._ttl = duration_seconds(idle_time_to_live, "idle_time_to_live")
        self._limit = require_int(max_active_groups, "max_active_groups", minimum=1)
        self._source = source
        self._hub = hub
        self._entries: dict[str, _Entry[C]] = {}
        # Only idle, unheld keys, longest idle first: expiry never scans live groups,
        # so a flood of new keys at the limit costs the same as one.
        self._idle: OrderedDict[str, _Entry[C]] = OrderedDict()
        self._latest_idle = float("-inf")
        self._creating: set[str] = set()
        self._closed = False
        self._throughput_groups = 0
        self._rate_limit_total = 0
        self._high_water_mark = 0
        self._evictions = 0
        self._refusals = 0

    @property
    def idle_time_to_live(self) -> float:
        """How long a group stays idle before it may be evicted, in seconds."""
        return self._ttl

    @property
    def max_active_groups(self) -> int:
        """The largest number of live groups."""
        return self._limit

    # -- submission ---------------------------------------------------------

    def submit(self, key: str, now: float, into: Callable[[C], R]) -> R:
        """Get or create the child of `key` and hand it to `into`, as one step.

        The group cannot be evicted until `into` returns. Any use, a refused one
        included, restarts the idle time.
        """
        if self._closed:
            raise ControllerClosedError(source=self._source)
        events: list[LimitfulEvent] = []
        try:
            entry = self._entries.get(key)
            if entry is None:
                entry = self._create(key, now, events)
        except BaseException:
            self._emit(events)
            raise
        entry.holds += 1
        self._idle.pop(key, None)
        try:
            self._emit(events)  # the hold keeps the child safe from listeners
            return into(entry.child)
        finally:
            entry.holds -= 1
            self._note_idle(key, entry, now)

    def observe(self, key: str, now: float) -> None:
        """Look at `key` again; call it each time a job of the group ends."""
        entry = self._entries.get(key)
        if entry is not None:
            self._note_idle(key, entry, now)

    def _note_idle(self, key: str, entry: "_Entry[C]", now: float) -> None:
        if entry.holds or not entry.child.idle:
            self._idle.pop(key, None)
        elif key not in self._idle:
            # Clamped so the order of the idle list is always the order of expiry.
            self._latest_idle = entry.idle_since = max(now, self._latest_idle)
            self._idle[key] = entry

    def _create(self, key: str, now: float, events: list[LimitfulEvent]) -> "_Entry[C]":
        if key in self._creating:
            raise RuntimeError(f"configure_group submitted to the group {key!r} it is configuring")
        if len(self._entries) + len(self._creating) >= self._limit:
            self._sweep(now, events)
        if len(self._entries) + len(self._creating) >= self._limit:
            self._refusals += 1
            events.append(GroupCapacityReached(self._source, now, key, len(self._entries)))
            raise GroupCapacityReachedError(source=self._source)
        self._creating.add(key)
        try:
            config = self._configured(key)
            entry = _Entry(self._create_child(key, config), config)
        except Exception as error:
            raise GroupResolutionError(key, source=self._source) from error
        finally:
            self._creating.discard(key)
        self._entries[key] = entry
        self._count(entry.config, 1)
        self._high_water_mark = max(self._high_water_mark, len(self._entries))
        events.append(GroupCreated(self._source, now, key, len(self._entries)))
        return entry

    def _configured(self, key: str) -> GroupConfig:
        # Untyped callers can return anything, so check what the annotation promises.
        config = cast("object", self._configure_group(key))
        if isinstance(config, GroupConfig):
            return config
        if inspect.iscoroutine(config):
            config.close()
        raise TypeError(f"configure_group must return a GroupConfig, got {type(config).__name__}")

    def _count(self, config: GroupConfig, step: int) -> None:
        if config.per is None:
            self._rate_limit_total += step * config.limit
        else:
            self._throughput_groups += step

    # -- expiry -------------------------------------------------------------

    def next_expiry(self) -> float | None:
        """When `expire` may next have something to do, or `None` for never."""
        if self._closed or not self._idle:
            return None
        return next(iter(self._idle.values())).idle_since + self._ttl

    def expire(self, now: float) -> list[str]:
        """Evict every group idle for the whole time to live; return their keys."""
        if self._closed:
            return []
        events: list[LimitfulEvent] = []
        evicted = self._sweep(now, events)
        self._emit(events)
        return evicted

    def _sweep(self, now: float, events: list[LimitfulEvent]) -> list[str]:
        evicted: list[str] = []
        while self._idle:
            key, entry = next(iter(self._idle.items()))
            if not self._due(entry.idle_since + self._ttl, now):
                break
            del self._idle[key]
            if not entry.child.idle:
                continue  # a missed `observe`; live work is never evicted
            del self._entries[key]
            self._count(entry.config, -1)
            self._evictions += 1
            entry.child.close()
            evicted.append(key)
            events.append(
                GroupEvicted(self._source, now, key, len(self._entries), now - entry.idle_since)
            )
        return evicted

    def _due(self, expiry: float, now: float) -> bool:
        return now + _NOISE >= expiry

    def _emit(self, events: list[LimitfulEvent]) -> None:
        while events:
            self._hub.emit(events.pop(0))

    # -- reading ------------------------------------------------------------

    def can_admit(self, key: str, now: float) -> bool:
        """Whether `key` is live or there is room for it. Changes nothing."""
        if self._closed:
            return False
        if key in self._entries or len(self._entries) + len(self._creating) < self._limit:
            return True
        expiry = self.next_expiry()
        return expiry is not None and self._due(expiry, now)

    def get(self, key: str) -> C | None:
        """The live child of `key`. Looking does not count as a use."""
        entry = self._entries.get(key)
        return None if entry is None else entry.child

    def children(self) -> list[tuple[str, C]]:
        """Every live group, oldest first."""
        return [(key, entry.child) for key, entry in self._entries.items()]

    def snapshot(self, *, global_concurrency: int | None) -> DynamicSnapshot:
        """Counts now, and the worst-case concurrency under `global_concurrency`."""
        exposure: int | Literal["unbounded"]
        if global_concurrency is not None:
            exposure = global_concurrency
        elif self._throughput_groups:
            exposure = "unbounded"
        else:
            exposure = self._rate_limit_total
        active = len(self._entries)
        return DynamicSnapshot(
            active_groups=active,
            rate_groups=active - self._throughput_groups,
            throughput_groups=self._throughput_groups,
            high_water_mark=self._high_water_mark,
            evictions=self._evictions,
            refusals=self._refusals,
            aggregate_exposure=exposure,
        )

    # -- shutdown -----------------------------------------------------------

    def close(self) -> None:
        """Take no more submissions and evict nothing; live work is left to finish."""
        self._closed = True

    def dispose(self) -> None:
        """Close every child and forget it. Only once all of them are idle."""
        if any(entry.holds or not entry.child.idle for entry in self._entries.values()):
            raise RuntimeError("a group table with live work cannot be disposed")
        self.close()
        self._idle.clear()
        while self._entries:
            key = next(iter(self._entries))
            entry = self._entries.pop(key)
            self._count(entry.config, -1)
            entry.child.close()
