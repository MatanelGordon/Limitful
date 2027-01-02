"""A `prometheus_client` collector over utility snapshots; install `limitful[prometheus]`.

`prometheus_client` scrapes from its own thread and Limitful objects belong to
the event loop. So the loop copies numbers out of the snapshots on a timer, and
a scrape reads only that copy.
"""

import asyncio
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Protocol, cast

try:
    from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, Metric
    from prometheus_client.registry import Collector
except ModuleNotFoundError as error:
    if (error.name or "").split(".")[0] != "prometheus_client":
        raise
    raise ImportError("install limitful[prometheus]") from error

from ._errors import describe
from ._resource import CloseMode, Resource
from ._time import Clock, duration_seconds

__all__ = ["LimitfulCollector", "SnapshotSource"]

# The fields of `totals` that say how a submission ended, and their label values
# (spelled as `JobFinished.outcome`). `accepted` and `started` are not outcomes:
# adding them to the same counter would count one job several times.
_OUTCOMES = (
    ("succeeded", "succeeded"),
    ("failed", "failed"),
    ("rejected", "rejected"),
    ("cancelled", "cancelled"),
    ("timed_out", "timed-out"),
)


class SnapshotSource(Protocol):
    """What a collector can read: a name and a `snapshot()`, as every utility has."""

    @property
    def name(self) -> str:
        """The value of the `name` label."""
        ...

    def snapshot(self) -> object:
        """The counts at this moment."""
        ...


@dataclass(frozen=True, slots=True)
class _Reading:
    """The numbers of one snapshot. Nothing of the utility or of the user is kept."""

    name: str
    taken_at: float
    in_flight: int | None
    queued: int | None
    waiting: int | None
    effective_limit: int | None
    outcomes: tuple[tuple[str, int], ...]


def _count(source: object, field: str) -> int | None:
    """The integer in `field`, or `None` for a snapshot that does not have one."""
    value: object = getattr(source, field, None)
    return value if isinstance(value, int) else None


def _parts(snapshot: object) -> tuple[object, ...]:
    """The group snapshots of a grouped snapshot, else the snapshot itself."""
    groups: object = getattr(snapshot, "groups", None)
    if isinstance(groups, Mapping):
        return tuple(cast("Mapping[object, object]", groups).values())
    return (snapshot,)


def _sum(sources: Iterable[object], field: str) -> int | None:
    """`field` added over `sources`, or `None` unless every one of them has it."""
    found: list[int] = []
    for source in sources:
        value = _count(source, field)
        if value is None:
            return None
        found.append(value)
    return sum(found) if found else None


def _read(name: str, snapshot: object, taken_at: float) -> _Reading:
    parts = _parts(snapshot)
    totals = tuple(getattr(part, "totals", None) for part in parts)
    outcomes: list[tuple[str, int]] = []
    for field, label in _OUTCOMES:
        value = _sum(totals, field)
        if value is not None:
            outcomes.append((label, value))
    limit = _count(snapshot, "effective_concurrency")
    return _Reading(
        name=name,
        taken_at=taken_at,
        in_flight=_count(snapshot, "in_flight"),
        queued=_sum(parts, "queued"),
        waiting=_sum(parts, "waiting_for_queue"),
        effective_limit=_count(snapshot, "effective_limit") if limit is None else limit,
        outcomes=tuple(outcomes),
    )


def _checked(targets: Sequence[SnapshotSource]) -> tuple[tuple[str, SnapshotSource], ...]:
    found: dict[str, SnapshotSource] = {}
    for target in targets:
        name: object = getattr(target, "name", None)
        if not isinstance(name, str) or not callable(getattr(target, "snapshot", None)):
            raise TypeError(
                f"each target needs a name and a snapshot() method, got {type(target).__name__}"
            )
        if name in found:
            raise ValueError(
                f"two targets are named {describe(name)}: their samples would have the same "
                "labels. Give each utility its own name=."
            )
        found[name] = target
    return tuple(found.items())


def _families() -> tuple[
    GaugeMetricFamily,
    GaugeMetricFamily,
    GaugeMetricFamily,
    GaugeMetricFamily,
    CounterMetricFamily,
    GaugeMetricFamily,
]:
    def gauge(name: str, help_text: str) -> GaugeMetricFamily:
        return GaugeMetricFamily(name, help_text, labels=["name"])

    return (
        gauge("limitful_in_flight", "Jobs running now."),
        gauge("limitful_queued", "Jobs or items waiting in the queue."),
        gauge("limitful_waiting", "Callers waiting for room in a full queue."),
        gauge("limitful_effective_limit", "The limit being enforced now."),
        CounterMetricFamily(
            "limitful_jobs", "Jobs or items by how they ended.", labels=["name", "outcome"]
        ),
        gauge("limitful_snapshot_age_seconds", "Seconds since these values were copied."),
    )


class LimitfulCollector(Resource, Collector):
    """Copies numbers from snapshots on the event loop; scrapes read only the copy.

    `async with` copies once and then every `every` seconds. Register it after
    entering it. After it closes, a scrape still returns the last copy, with a
    growing age. An injected `clock` has its `now()` called from the scrape thread.
    """

    def __init__(
        self,
        targets: Sequence[SnapshotSource],
        *,
        every: float | timedelta = 5.0,
        clock: Clock | None = None,
    ) -> None:
        self._every = duration_seconds(every, "every")
        self._targets = _checked(targets)
        super().__init__(kind="limitful-collector", clock=clock)
        # `LoopClock` asks for the running loop, which a scrape thread does not have.
        self._now = time.monotonic if clock is None else clock.now
        # The last good reading of each target, touched on the loop only.
        self._latest: dict[str, _Reading] = {}
        # Replaced whole, never changed: the one thing the scrape thread reads.
        self._published: tuple[_Reading, ...] = ()
        self._refresher: asyncio.Task[None] | None = None

    def describe(self) -> Iterable[Metric]:
        """The families this collector can expose, so registering reserves their names."""
        return _families()

    def collect(self) -> Iterable[Metric]:
        """The last copy as metric families. Safe to call from any thread."""
        readings = self._published
        now = self._now()
        families = _families()
        in_flight, queued, waiting, limit, jobs, age = families
        for reading in readings:
            labels = [reading.name]
            for family, value in (
                (in_flight, reading.in_flight),
                (queued, reading.queued),
                (waiting, reading.waiting),
                (limit, reading.effective_limit),
            ):
                if value is not None:
                    family.add_metric(labels, value)
            for outcome, count in reading.outcomes:
                jobs.add_metric([reading.name, outcome], count)
            age.add_metric(labels, max(0.0, now - reading.taken_at))
        return [family for family in families if family.samples]

    def _copy(self) -> None:
        for name, target in self._targets:
            try:
                self._latest[name] = _read(name, target.snapshot(), self._now())
            except Exception as error:
                # The others are still copied; this one keeps its last reading and ages.
                asyncio.get_running_loop().call_exception_handler(
                    {
                        "message": f"copying the snapshot of {describe(name)} failed",
                        "exception": error,
                    }
                )
        self._published = tuple(self._latest.values())

    async def _refresh(self) -> None:
        try:
            while True:
                await self._clock.sleep_until(self._clock.now() + self._every)
                self._copy()
        except Exception as error:
            # Only an injected clock can get here. The age of the last copy shows it too.
            asyncio.get_running_loop().call_exception_handler(
                {"message": f"{describe(self.name)} stopped refreshing", "exception": error}
            )

    async def _on_enter(self) -> None:
        self._copy()
        # The exception handler is the application's code and may have closed us.
        if self._state == "running":
            self._refresher = asyncio.get_running_loop().create_task(self._refresh())

    def _begin_close(self, mode: CloseMode) -> None:
        # Nothing is queued here, so both modes stop the refresh at once.
        if self._refresher is not None:
            self._refresher.cancel()

    def _escalate_close(self) -> None:
        """Nothing to add: closing already stopped the refresh."""

    async def _wait_closed(self) -> None:
        if self._refresher is not None:
            await asyncio.wait((self._refresher,))
