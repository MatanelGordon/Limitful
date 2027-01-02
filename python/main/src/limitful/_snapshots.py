"""Frozen point-in-time values of the controllers: counts and configuration only."""

from dataclasses import dataclass
from typing import Literal

from ._events import ResourceState
from ._groups import DynamicSnapshot as _GroupCounts


@dataclass(frozen=True, slots=True)
class JobTotals:
    """How many submissions met each fate since the controller was created."""

    accepted: int
    started: int
    succeeded: int
    failed: int
    rejected: int
    cancelled: int
    timed_out: int


@dataclass(frozen=True, slots=True)
class ScopeStatus:
    """What a scope reports about its coordination right now."""

    mode: Literal["local", "accurate", "loose"]
    state: Literal["healthy", "degraded", "recovering"]
    live_instances: int


@dataclass(frozen=True, slots=True)
class SyncStatus(ScopeStatus):
    """The scope status plus the share this controller enforces."""

    local_share: int


@dataclass(frozen=True, slots=True)
class ControllerSnapshot:
    """What every controller reports."""

    name: str
    state: ResourceState
    in_flight: int
    queued: int
    waiting_for_queue: int
    max_queued: int
    totals: JobTotals
    synchronization: SyncStatus


@dataclass(frozen=True, slots=True)
class RateControllerSnapshot(ControllerSnapshot):
    """A `RateController` at one moment."""

    concurrency: int
    effective_concurrency: int


@dataclass(frozen=True, slots=True)
class DynamicSnapshot(_GroupCounts):
    """A `DynamicGroupController` at one moment.

    `totals` counts the jobs of every group there has been, evicted ones included.
    """

    totals: JobTotals
