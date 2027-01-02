"""The live groups of a dynamic controller: creation, the key limit, idle eviction.

The table holds no timers, tasks or locks. Every method is synchronous, so one
call cannot be interleaved with another from a different task; the only code
that can run in the middle of one is the caller's own (`configure_group`,
listeners, the submission), and the table is consistent when it does.

Events are collected as the state changes and handed to the hub as one batch,
so every listener sees them in the order the changes happened. Dynamic keys are
often credentials: no message the table writes contains one.
"""

import asyncio
import heapq
import inspect
import itertools
import sys
from collections import OrderedDict
from collections.abc import Callable
from dataclasses import dataclass
from datetime import timedelta
from typing import Generic, Literal, Protocol, TypeVar, cast

from .._errors import (
    ControllerClosedError,
    GroupCapacityReachedError,
    GroupResolutionError,
    describe,
)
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
from ._recovery import recovery_seconds, starts_full

# The clocks and the timers count a deadline this close as reached.
_NOISE = 1e-9
# Unlisted groups looked at again per refusal or expiry, so that a missed
# `observe` is found without ever walking all of them.
_RECHECK = 8
# Outdated expiry records kept before the heap is rebuilt.
_SLACK = 32


class GroupChild(Protocol):
    """What the table needs from a group's child."""

    @property
    def idle(self) -> bool:
        """Nothing is waiting for the queue, queued, reserved or running."""
        ...

    @property
    def unused(self) -> bool:
        """No job has ever started, so nothing has been spent."""
        ...

    def close(self) -> None:
        """Release an idle child. Called once.

        What it raises is reported, except by `dispose`, which raises it.
        """
        ...


C = TypeVar("C", bound=GroupChild)
R = TypeVar("R")


def _require_done(result: object) -> None:
    """Refuse a submission that has not happened yet when the hold is dropped."""
    if not inspect.isawaitable(result):
        return
    if inspect.iscoroutine(result):
        result.close()  # it will never run, so do not leave a "never awaited" warning
    raise TypeError("the submission callback must be synchronous and return nothing to await")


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
    keep: float  # how long it must stay idle once a job has started
    unused_keep: float  # the same while no job has
    order: int = 0  # which expiry record is current
    holds: int = 0  # submissions in progress; a held group is never evicted
    idle_since: float = 0.0  # meaningful only while the key is listed as idle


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
        sweep_limit: int | None = None,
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
        # The most one sweep evicts, so that it cannot stall the loop; the rest
        # stay due, and `next_expiry` says so.
        self._sweep_limit = sys.maxsize if sweep_limit is None else sweep_limit
        # Every live group is in `_entries` and in exactly one of the next two.
        self._entries: dict[str, _Entry[C]] = {}
        # Idle and unheld. Expiry never walks live groups, so a flood of new
        # keys at the limit costs the same as one.
        self._idle: dict[str, _Entry[C]] = {}
        # A heap of (expiry, order, key, entry), one current record per idle
        # group. Groups are kept for different times, so idle order is not
        # expiry order. A record of a group used since is skipped when met.
        self._expiries: list[tuple[float, int, str, _Entry[C]]] = []
        self._orders = itertools.count()
        # The rest, in the order `_recheck` looks at them again.
        self._unlisted: OrderedDict[str, _Entry[C]] = OrderedDict()
        self._latest_idle = float("-inf")
        self._creating: set[str] = set()
        self._closed = False
        self._outbox: list[LimitfulEvent] = []
        self._close_errors: list[Exception] = []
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

        The group cannot be evicted until `into` returns, which must be a plain
        function. Any use, a refused one included, restarts the idle time.
        """
        self._require_open()
        try:
            entry = self._entries.get(key)
            if entry is None:
                entry = self._create(key, now)
        except BaseException:
            self._publish()
            raise
        entry.holds += 1
        self._unlist(key, entry)
        try:
            self._publish()  # the hold keeps the child safe from listeners
            self._require_open()  # one of them may have closed the table
            result = into(entry.child)
            _require_done(result)
            return result
        finally:
            entry.holds -= 1
            self._note_idle(key, entry, now)

    def observe(self, key: str, now: float) -> None:
        """Look at `key` again; call it once the group's child has really become idle.

        Really idle means its capacity is released. A caller can be answered
        long before that, so the end of the caller's wait is not the signal.
        """
        entry = self._entries.get(key)
        if entry is not None:
            self._note_idle(key, entry, now)

    def _note_idle(self, key: str, entry: "_Entry[C]", now: float) -> None:
        if entry.holds or not entry.child.idle:
            self._unlist(key, entry)
        elif key not in self._idle:
            del self._unlisted[key]
            # Clamped so that idle times never go backwards.
            self._latest_idle = entry.idle_since = max(now, self._latest_idle)
            self._idle[key] = entry
            self._schedule(key, entry)

    def _schedule(self, key: str, entry: "_Entry[C]") -> None:
        entry.order = next(self._orders)
        keep = entry.unused_keep if entry.child.unused else entry.keep
        record = (entry.idle_since + keep, entry.order, key, entry)
        heapq.heappush(self._expiries, record)
        if len(self._expiries) > 2 * len(self._idle) + _SLACK:
            self._expiries = [r for r in self._expiries if self._current(r)]
            heapq.heapify(self._expiries)

    def _current(self, record: "tuple[float, int, str, _Entry[C]]") -> bool:
        _, order, key, entry = record
        return entry.order == order and self._idle.get(key) is entry

    def _first(self) -> "tuple[float, int, str, _Entry[C]] | None":
        """The idle group that expires first."""
        while self._expiries and not self._current(self._expiries[0]):
            heapq.heappop(self._expiries)
        return self._expiries[0] if self._expiries else None

    def _unlist(self, key: str, entry: "_Entry[C]") -> None:
        if self._idle.pop(key, None) is not None:
            self._unlisted[key] = entry

    def _recheck(self, now: float) -> None:
        for _ in range(min(_RECHECK, len(self._unlisted))):
            key, entry = next(iter(self._unlisted.items()))
            self._unlisted.move_to_end(key)
            self._note_idle(key, entry, now)

    def _require_open(self) -> None:
        if self._closed:
            raise ControllerClosedError(source=self._source)

    def _full(self) -> bool:
        return len(self._entries) + len(self._creating) >= self._limit

    def _create(self, key: str, now: float) -> "_Entry[C]":
        """Make and store the entry of a new key, or refuse it.

        Making room closes children, and a `close` may submit to this very key:
        the entry that call made is returned, so a key has one child.

        A group being configured counts against the limit before it is live, so
        a refusal made meanwhile reports fewer `active_groups` than the limit.
        """
        if key in self._creating:
            raise RuntimeError("configure_group submitted to the group it is configuring")
        if self._full():
            self._sweep(now)
            entry = self._entries.get(key)
            if entry is not None:
                return entry
        if self._full():
            self._recheck(now)
            self._refusals += 1
            if self._hub.has_listeners:
                self._outbox.append(
                    GroupCapacityReached(self._source, now, key, len(self._entries))
                )
            raise GroupCapacityReachedError(source=self._source)
        self._creating.add(key)
        try:
            entry = self._build(key)
        finally:
            self._creating.discard(key)
        self._entries[key] = self._unlisted[key] = entry
        self._count(entry.config, 1)
        self._high_water_mark = max(self._high_water_mark, len(self._entries))
        if self._hub.has_listeners:
            self._outbox.append(GroupCreated(self._source, now, key, len(self._entries)))
        return entry

    def _build(self, key: str) -> "_Entry[C]":
        # Both calls are the caller's code, which may close the table.
        try:
            config = self._configured(key)
        except Exception as error:
            raise self._unresolved(key) from error
        self._require_open()
        try:
            child = self._create_child(key, config)
        except Exception as error:
            raise self._unresolved(key) from error
        if self._closed:
            self._close_child(child)
            raise ControllerClosedError(source=self._source)
        # A group still recovering is not evictable, whatever the time to live.
        keep = max(self._ttl, recovery_seconds(config))
        return _Entry(child, config, keep, self._ttl if starts_full(config) else keep)

    def _unresolved(self, key: str) -> GroupResolutionError:
        return GroupResolutionError(
            key,
            message="configure_group failed or its child could not be built",
            source=self._source,
        )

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
        if self._closed or (first := self._first()) is None:
            return None
        return first[0]

    def expire(self, now: float) -> list[str]:
        """Evict every group idle for as long as it is kept; return their keys.

        That is the time to live, or, for a throughput group that has started a
        job or did not start full, its recovery time if longer.

        A child that fails to close is still evicted; the failure goes to the
        loop's exception handler.
        """
        if self._closed:
            return []
        try:
            evicted = self._sweep(now)
            self._recheck(now)
        finally:
            self._publish()
        return evicted

    def _sweep(self, now: float) -> list[str]:
        evicted: list[str] = []
        while len(evicted) < self._sweep_limit and (first := self._first()) is not None:
            expiry, _, key, entry = first
            if not self._due(expiry, now):  # what `next_expiry` returns
                break
            if not entry.child.idle:
                self._unlist(key, entry)  # it went busy unannounced; never evict live work
                continue
            heapq.heappop(self._expiries)
            del self._idle[key]
            del self._entries[key]
            self._count(entry.config, -1)
            self._evictions += 1
            evicted.append(key)
            # Recorded first: the eviction has happened whatever `close` does.
            if self._hub.has_listeners:
                idle_for = now - entry.idle_since
                self._outbox.append(
                    GroupEvicted(self._source, now, key, len(self._entries), idle_for)
                )
            self._close_child(entry.child)
        return evicted

    def _close_child(self, child: C) -> None:
        try:
            child.close()
        except Exception as error:
            self._close_errors.append(error)  # nobody's submission failed; report it

    def _due(self, expiry: float, now: float) -> bool:
        return now + _NOISE >= expiry

    def _publish(self) -> None:
        """Send what has happened: the events first, then the failed closes."""
        events, self._outbox = self._outbox, []
        errors, self._close_errors = self._close_errors, []
        if events:
            self._hub.emit_all(events)
        for error in errors:
            self._report(error)

    def _report(self, error: Exception) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            sys.excepthook(type(error), error, error.__traceback__)
            return
        # No key in the context: the default handler logs all of it.
        loop.call_exception_handler(
            {"message": f"closing a group of {describe(self._source)} failed", "exception": error}
        )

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
        """Close every child and forget it. Only once all of them are idle.

        Every child is closed before the first failure to close is raised here;
        the other failures are reported. A group still being configured is not
        live: its submission finds the table closed and closes its child. A call
        interrupted by a `BaseException` can be repeated to close the rest.
        """
        if any(entry.holds or not entry.child.idle for entry in self._entries.values()):
            raise RuntimeError("a group table with live work cannot be disposed")
        self.close()
        failures: list[Exception] = []
        try:
            self._close_all(failures)
        except BaseException:
            self._close_errors += failures
            self._publish()
            raise
        self._close_errors += failures[1:]
        self._publish()
        if failures:
            raise failures[0]

    def _close_all(self, failures: list[Exception]) -> None:
        # Not `next(iter(...))` per group: that walks over every slot already
        # emptied, which is quadratic.
        self._expiries.clear()
        for key in list(self._entries):
            entry = self._entries.pop(key, None)
            if entry is None:
                continue  # a child's `close` disposed the table as well
            # One by one, so an interrupted call leaves the table consistent.
            self._idle.pop(key, None)
            self._unlisted.pop(key, None)
            self._count(entry.config, -1)
            try:
                entry.child.close()
            except Exception as error:
                failures.append(error)
