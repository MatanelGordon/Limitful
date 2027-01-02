from collections.abc import Iterable, Sequence
from datetime import timedelta
from typing import Protocol

from prometheus_client.core import Metric
from prometheus_client.registry import Collector

from . import Clock
from ._resources import Resource


class SnapshotSource(Protocol):
    """What a collector can read: a name and a `snapshot()`."""

    @property
    def name(self) -> str:
        raise NotImplementedError

    def snapshot(self) -> object:
        raise NotImplementedError


class LimitfulCollector(Resource, Collector):
    """Copies numbers from snapshots on the event loop; scrapes read only the copy."""

    def __init__(self, targets: Sequence[SnapshotSource], *, every: float | timedelta = 5.0,
                 clock: Clock | None = None) -> None:
        raise NotImplementedError

    def describe(self) -> Iterable[Metric]:
        raise NotImplementedError

    def collect(self) -> Iterable[Metric]:
        raise NotImplementedError
