"""What a controller needs to run an `AdaptiveEngine`: the timer, the outcomes, the order.

A controller makes the engine with `build_engine`, reports `engine.check()` as
warnings from its constructor, starts its gate at `engine.effective`, and then:

    driver = AdaptiveDriver(engine, dispatcher=..., hub=..., source=...,
                            set_limit=..., utilization=..., queued=..., busy=...)
    driver.follow(scheduler)    # each queue whose work the limit holds back
    driver.set_ceiling(number)  # on a live change of the controller's number
    with driver.closing():      # around the shutdown in `_begin_close`
        super()._begin_close(mode)
    driver.stop()               # when its queue is thrown away, as on eviction

Sampling starts when there is work, one interval later, and ends at the first
tick that finds none. Every change is applied in one order: write the limit,
emit the events, then pump, so the `JobStarted` of a raise never comes before
its `EffectiveLimitChanged`. Nothing here awaits.
"""

from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any

from .._events import EventHub, OutcomeClass
from .._scheduler import Dispatcher, Scheduler
from .._scheduler._timers import TimerHandle
from ._engine import AdaptiveEngine, Adjustment
from ._values import AdaptiveCapacityPolicy, is_async


def build_engine(
    policy: AdaptiveCapacityPolicy[Any] | None,
    *,
    ceiling: int,
    classify: Callable[[Exception], OutcomeClass] | None,
) -> AdaptiveEngine | None:
    """The engine for `adaptive=`, or `None` without it: then `classify` is never called."""
    if policy is not None:
        return AdaptiveEngine(policy, ceiling=ceiling, classify=classify)
    # A wrong classifier is a configuration mistake with or without a policy.
    _require_classifier(classify)
    return None


# `object`: an untyped caller can pass anything, whatever the annotation says.
def _require_classifier(classify: object) -> None:
    if classify is not None and (not callable(classify) or is_async(classify)):
        raise TypeError("classify must be a plain function (not an async one) or None")


class AdaptiveDriver:
    """Samples one engine on the dispatcher's timers and enforces what it answers.

    `set_limit` writes the effective limit into the controller's gate.
    `utilization` is the share of that limit in use, `queued` the queue length,
    and `busy` is whether anything the limit covers is waiting, queued or running.
    """

    def __init__(
        self,
        engine: AdaptiveEngine,
        *,
        dispatcher: Dispatcher,
        hub: EventHub,
        source: str,
        set_limit: Callable[[int], None],
        utilization: Callable[[], float],
        queued: Callable[[], int],
        busy: Callable[[], bool],
    ) -> None:
        self.engine = engine
        self._dispatcher = dispatcher
        self._clock = dispatcher.clock
        self._hub = hub
        self._source = source
        self._set_limit = set_limit
        self._utilization = utilization
        self._queued = queued
        self._busy = busy
        self._timer: TimerHandle | None = None

    def follow(self, scheduler: Scheduler) -> None:
        """Take this queue's work as the reason to sample and its runs as outcomes."""
        scheduler.on_busy = self.wake
        scheduler.on_ran = self.ran

    def wake(self) -> None:
        """There is work: sample in one interval, unless sampling already."""
        # Not restarted while armed, so a queue that empties and fills again
        # between two ticks keeps its rhythm.
        if self._timer is None or not self._timer.active:
            self._arm()

    def ran(self, error: BaseException | None) -> None:
        """Record a job that ran to its end: `None` for success, else what ended it."""
        if error is None:
            self.engine.record("success")
            return
        try:
            adjustment = self.engine.record_failure(error)
        finally:
            # A stop signal from `classify` propagates after the limit was lowered.
            self._set_limit(self.engine.effective)
        self._apply(adjustment)

    def set_ceiling(self, ceiling: int) -> None:
        """The controller's number changed."""
        self._apply(self.engine.set_ceiling(ceiling))

    @contextmanager
    def closing(self) -> Generator[None, None, None]:
        """Shutdown has begun: end any overclock; the limit only goes down from here.

        The limit is written before the block, so the shutdown's pump starts
        nothing above nominal, and announced after it, so no listener of the
        change finds a controller that still takes work.
        """
        adjustment = self.engine.close()
        self._set_limit(self.engine.effective)
        try:
            yield
        finally:
            self._apply(adjustment)

    def stop(self) -> None:
        """Cancel the sampling timer."""
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _arm(self) -> None:
        self.stop()
        self._timer = self._dispatcher.timers.call_at(
            self._clock.now() + self.engine.interval, self._tick
        )

    def _tick(self) -> None:
        if not self._busy():
            # Only now, not when the count reached zero: a momentary zero must not
            # end an overclock and cost a cooldown.
            self._apply(self.engine.idle())
            return
        self._arm()  # first, so that a raising policy cannot end the sampling
        # What became eligible at this very instant counts as in use.
        self._dispatcher.pump()
        try:
            adjustment = self.engine.evaluate(
                now=self._clock.now(), utilization=self._utilization(), queued=self._queued()
            )
        finally:
            self._set_limit(self.engine.effective)
        self._apply(adjustment)

    def _apply(self, adjustment: Adjustment) -> None:
        self._set_limit(self.engine.effective)
        if self._hub.has_listeners:
            for event in adjustment.events(self._source, self._clock.now()):
                self._hub.emit(event)
        if adjustment.current > adjustment.previous:
            # A listener may have submitted, closed or changed the limit: the pump
            # reads the gate and the queue as they are now.
            self._dispatcher.pump()
