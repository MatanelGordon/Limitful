"""A stand-in target and a way to read what a collector exposes."""

import threading
from dataclasses import dataclass

from prometheus_client import CollectorRegistry, generate_latest

from limitful.prometheus import LimitfulCollector


@dataclass(frozen=True)
class OneInFlight:
    in_flight: int = 1


class FakeTarget:
    """A name and a `snapshot()`: it records which thread asked, and can be made to raise."""

    def __init__(self, name: str, snapshot: object = OneInFlight()) -> None:
        self._name = name
        self._snapshot = snapshot
        self.error: Exception | None = None
        self.threads: list[int] = []

    @property
    def name(self) -> str:
        return self._name

    def snapshot(self) -> object:
        self.threads.append(threading.get_ident())
        if self.error is not None:
            raise self.error
        return self._snapshot


def samples(collector: LimitfulCollector) -> dict[tuple[str, ...], float]:
    """Every sample as (metric, name) or (metric, name, outcome) to its value."""
    found: dict[tuple[str, ...], float] = {}
    for family in collector.collect():
        for sample in family.samples:
            outcome = sample.labels.get("outcome")
            key = (sample.name, sample.labels["name"])
            found[key if outcome is None else (*key, outcome)] = sample.value
    return found


def exposition(collector: LimitfulCollector) -> str:
    """The text a scrape of a registry holding only `collector` would return."""
    registry = CollectorRegistry()
    registry.register(collector)
    try:
        return generate_latest(registry).decode()
    finally:
        registry.unregister(collector)
