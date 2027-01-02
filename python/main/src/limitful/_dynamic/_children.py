"""What a dynamic controller keeps per group, and the counts that outlive a group.

A new policy kind is one more child class and one branch in `build_child`.
"""

import warnings
from collections.abc import Callable
from typing import cast

from .._adaptive._driver import AdaptiveDriver, build_engine
from .._adaptive._engine import AdaptiveEngine
from .._errors import InvalidJobOptionsError, LimitfulWarning
from .._events import EventHub, ResourceState
from .._groups import GroupConfig
from .._options import ParsedJobOptions, StartEstimate, Strategy
from .._scheduler import ConcurrencyGate, Dispatcher, Query, Scheduler, queue_settings
from .._snapshots import (
    JobTotals,
    RateControllerSnapshot,
    SyncStatus,
    ThroughputControllerSnapshot,
)
from .._throughput._meter import ThroughputGate, build_gate
from .._throughput._metered import MeteredScheduler, require_possible, utilization

_NONE_YET = JobTotals(0, 0, 0, 0, 0, 0, 0)


class UnsupportedGroupError(ValueError):
    """A `GroupConfig` that asks for something not enforced yet."""


class _Child:
    """What every group has: its config, its scheduler and its place in the ledger."""

    __slots__ = ("_retire", "config", "driver", "folded", "scheduler")

    def __init__(
        self, config: GroupConfig, scheduler: Scheduler, retire: "Callable[[Child], None]"
    ) -> None:
        self.config = config
        self.scheduler = scheduler
        # How much of the scheduler's counts the ledger already holds.
        self.folded = _NONE_YET
        self._retire = retire
        # Samples this group's adaptive policy; `None` without one.
        self.driver: AdaptiveDriver | None = None

    @property
    def idle(self) -> bool:
        """Nothing is waiting, queued or running, cancelled work included."""
        return self.scheduler.idle

    @property
    def unused(self) -> bool:
        """No job has ever started here."""
        return not self.scheduler.totals().started

    def close(self) -> None:
        """Leave the dispatcher. The group table calls this once, on an idle group."""
        if self.driver is not None:
            self.driver.stop()  # the adapted limit goes with the group
        self._retire(cast("Child", self))  # every child is one of the two


class RateChild(_Child):
    """One group under a concurrency limit: its gate and its scheduler."""

    __slots__ = ("_gate",)

    def __init__(
        self,
        config: GroupConfig,
        scheduler: Scheduler,
        gate: ConcurrencyGate,
        retire: "Callable[[Child], None]",
    ) -> None:
        super().__init__(config, scheduler, retire)
        self._gate = gate

    def check_cost(self, cost: int, *, given: bool) -> None:
        """A rate group spends no credits (D-116)."""
        if given:
            raise InvalidJobOptionsError(
                "cost is not supported by a rate group; only a throughput group spends it",
                source=self.scheduler.source,
            )

    def estimated_start_at(self, options: ParsedJobOptions, now: float) -> StartEstimate | None:
        """Always `None`: a slot frees when user code ends."""
        return None

    def snapshot(self, name: str, state: ResourceState) -> RateControllerSnapshot:
        """This group's counts and limit now."""
        scheduler = self.scheduler
        limit = self._gate.limit
        return RateControllerSnapshot(
            name=name,
            state=state,
            in_flight=scheduler.in_flight,
            queued=scheduler.queued,
            waiting_for_queue=scheduler.waiting_for_queue,
            max_queued=scheduler.settings.max_queued,
            totals=scheduler.totals(),
            synchronization=SyncStatus("local", "healthy", 1, limit),
            concurrency=self.config.limit,
            effective_concurrency=limit,
        )


class ThroughputChild(_Child):
    """One group under a throughput limit: its gate and its metered scheduler."""

    __slots__ = ("_gate", "_now")

    def __init__(
        self,
        config: GroupConfig,
        scheduler: MeteredScheduler,
        gate: ThroughputGate,
        retire: "Callable[[Child], None]",
        now: Callable[[], float],
    ) -> None:
        super().__init__(config, scheduler, retire)
        self._gate = gate
        self._now = now

    def check_cost(self, cost: int, *, given: bool) -> None:
        """Refuse a cost this group could never grant."""
        require_possible(self._gate, cost, source=self.scheduler.source)

    def estimated_start_at(self, options: ParsedJobOptions, now: float) -> StartEstimate | None:
        """Computed from the limits and the queue, or `None` if nothing can say."""
        if self.scheduler.waiting_for_queue:
            return None
        at = self.scheduler.earliest_start(Query(options.cost, options.priority))
        if at is None:
            return None
        return StartEstimate(at=at, starts_in=max(0.0, at - now), basis="computed")

    def snapshot(self, name: str, state: ResourceState) -> ThroughputControllerSnapshot:
        """This group's counts, limits and balances now."""
        scheduler = self.scheduler
        reading = self._gate.reading(self._now())
        effective = min(reading.effective_limit, reading.limit_in_force)
        return ThroughputControllerSnapshot(
            name=name,
            state=state,
            in_flight=scheduler.in_flight,
            queued=scheduler.queued,
            waiting_for_queue=scheduler.waiting_for_queue,
            max_queued=scheduler.settings.max_queued,
            totals=scheduler.totals(),
            synchronization=SyncStatus("local", "healthy", 1, effective),
            limit=reading.limit,
            per=reading.per,
            effective_limit=effective,
            strategy=reading.strategy,
            available_credits=reading.available_credits,
            next_eligible_in=reading.next_eligible_in,
            quota=reading.quota,
            generation=0,
        )


Child = RateChild | ThroughputChild


def build_child(
    config: GroupConfig,
    *,
    key: str,
    dispatcher: Dispatcher,
    hub: EventHub,
    source: str,
    on_idle: Callable[[], None],
    retire: Callable[[Child], None],
) -> Child:
    """The child that enforces `config`, attached to `dispatcher`."""
    if config.clock is not None and config.clock is not dispatcher.clock:
        # One dispatcher has one clock, and the global ceiling needs one dispatcher.
        raise UnsupportedGroupError(
            "a per-group clock is not supported yet: every group runs on the controller's clock"
        )
    settings = queue_settings(
        max_queued=config.max_queued,
        overflow=config.overflow,
        pre_admission_timeout=config.pre_admission_timeout,
        queue_wait_timeout=config.queue_wait_timeout,
        execution_timeout=config.execution_timeout,
    )
    # Before anything is attached: a warning raised as an error must leave nothing behind.
    engine = build_engine(config.adaptive, ceiling=config.limit, classify=config.classify)
    if engine is not None:
        for message in engine.check():
            warnings.warn(message, LimitfulWarning, stacklevel=2)
    if config.per is not None:
        clock = dispatcher.clock
        meter = build_gate(
            config.limit,
            config.per,
            strategy=cast("Strategy", config.strategy),  # a throughput config always has one
            now=clock.now(),
            minimum_start_spacing=config.minimum_start_spacing,
            smooth=config.smooth,
            quota=config.quota,
        )
        metered = MeteredScheduler(
            dispatcher,
            hub,
            settings,
            source=source,
            gate=meter,
            group=key,
            on_idle=on_idle,
        )
        child: Child = ThroughputChild(config, metered, meter, retire, clock.now)
        if engine is not None:
            child.driver = _adapt_rate(engine, meter, metered, config.smooth, dispatcher, hub)
        return child
    gate = ConcurrencyGate(config.limit if engine is None else engine.effective)
    scheduler = Scheduler(
        dispatcher, hub, settings, source=source, gates=(gate,), group=key, on_idle=on_idle
    )
    child = RateChild(config, scheduler, gate, retire)
    if engine is not None:
        child.driver = _adapt_concurrency(engine, gate, scheduler, dispatcher, hub)
    return child


def _adapt_concurrency(
    engine: AdaptiveEngine,
    gate: ConcurrencyGate,
    scheduler: Scheduler,
    dispatcher: Dispatcher,
    hub: EventHub,
) -> AdaptiveDriver:
    def set_limit(limit: int) -> None:
        gate.limit = limit

    driver = AdaptiveDriver(
        engine,
        dispatcher=dispatcher,
        hub=hub,
        source=scheduler.source,
        set_limit=set_limit,
        utilization=lambda: gate.in_use / gate.limit,
        queued=lambda: scheduler.queued,
        busy=lambda: not scheduler.idle,
    )
    driver.follow(scheduler)
    return driver


def _adapt_rate(
    engine: AdaptiveEngine,
    gate: ThroughputGate,
    scheduler: MeteredScheduler,
    smooth: bool,
    dispatcher: Dispatcher,
    hub: EventHub,
) -> AdaptiveDriver:
    clock = dispatcher.clock

    def set_limit(limit: int) -> None:
        if limit != gate.effective_limit:
            gate.set_effective_limit(clock.now(), limit)

    set_limit(engine.effective)
    driver = AdaptiveDriver(
        engine,
        dispatcher=dispatcher,
        hub=hub,
        source=scheduler.source,
        set_limit=set_limit,
        utilization=lambda: utilization(
            gate, head_cost=scheduler.head_cost(), smooth=smooth, now=clock.now()
        ),
        queued=lambda: scheduler.queued,
        busy=lambda: not scheduler.idle,
    )
    driver.follow(scheduler)
    return driver


def _folded(base: JobTotals, now: JobTotals, before: JobTotals) -> JobTotals:
    """`base` plus what happened between `before` and `now`."""
    return JobTotals(
        accepted=base.accepted + now.accepted - before.accepted,
        started=base.started + now.started - before.started,
        succeeded=base.succeeded + now.succeeded - before.succeeded,
        failed=base.failed + now.failed - before.failed,
        rejected=base.rejected + now.rejected - before.rejected,
        cancelled=base.cancelled + now.cancelled - before.cancelled,
        timed_out=base.timed_out + now.timed_out - before.timed_out,
    )


class Ledger:
    """The job counts of every group there has been, without walking the idle ones."""

    __slots__ = ("_settled", "_unsettled")

    def __init__(self) -> None:
        self._settled = _NONE_YET
        # Only these may have counts that `_settled` does not hold yet.
        self._unsettled: dict[Child, None] = {}

    def touch(self, child: Child) -> None:
        """Call before anything that can change the child's counts."""
        self._unsettled[child] = None

    def settle(self, child: Child) -> None:
        """Take the child's counts in, and stop watching it once it is idle."""
        if child not in self._unsettled:
            return
        now = child.scheduler.totals()
        self._settled = _folded(self._settled, now, child.folded)
        child.folded = now
        if child.idle:
            del self._unsettled[child]

    def totals(self, *, refused: int) -> JobTotals:
        """Everything counted, plus the `refused` calls that never reached a group."""
        total = _folded(self._settled, JobTotals(0, 0, 0, 0, refused, 0, 0), _NONE_YET)
        for child in self._unsettled:
            total = _folded(total, child.scheduler.totals(), child.folded)
        return total
