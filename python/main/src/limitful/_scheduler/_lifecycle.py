"""Shutdown shared by every controller: drain, cancel-pending and the grace period."""

from collections.abc import Sequence

from .._events import ResourceState
from .._resource import CloseMode, Resource
from .._time import Clock, optional_seconds
from ._dispatcher import Dispatcher
from ._gates import Gate
from ._scheduler import Scheduler
from ._timers import TimerHandle


class ControllerResource(Resource):
    """A resource whose work is the jobs of one or more schedulers (D-248).

    A subclass creates its schedulers on `self._dispatcher` and keeps
    `self._schedulers()` returning the live ones.
    """

    def __init__(
        self,
        *,
        kind: str,
        name: str | None,
        clock: Clock | None,
        graceful_shutdown_period: object,
        gates: Sequence[Gate] = (),
    ) -> None:
        grace = optional_seconds(graceful_shutdown_period, "graceful_shutdown_period")
        super().__init__(kind=kind, name=name, clock=clock)
        self._dispatcher = Dispatcher(self._clock, gates=gates)
        self._grace = grace
        self._close_began = 0.0
        self._grace_timer: TimerHandle | None = None
        self._grace_over = False

    def _schedulers(self) -> Sequence[Scheduler]:
        raise NotImplementedError

    def _announce(self, current: ResourceState) -> None:
        # `StateChanged` comes before the shutdown hook, so its listeners must already
        # find the queues refusing work, and nothing they change may start or admit a
        # job. The hook pumps afterwards.
        for scheduler in self._schedulers():
            scheduler.stop_accepting()
        with self._dispatcher.held():
            super()._announce(current)

    def _begin_close(self, mode: CloseMode) -> None:
        self._close_began = self._clock.now()
        # A listener of the events below may pump (an eager task it starts can
        # escalate or change a limit); nothing moves until every queue has closed.
        with self._dispatcher.held():
            for scheduler in self._schedulers():
                scheduler.close()
            if mode == "cancel-pending":
                self._cancel_pending()
            else:
                self._start_grace()
        self._dispatcher.pump()

    def _escalate_close(self) -> None:
        with self._dispatcher.held():
            self._cancel_pending()
        self._dispatcher.pump()

    async def _wait_closed(self) -> None:
        await self._dispatcher.wait_idle()
        # Not in a `finally`: if this is cancelled, a later `aclose` waits again and
        # still needs the grace and stage timers.
        await self._dispatcher.timers.aclose()

    def _cancel_pending(self) -> None:
        # Queued first, so a freed slot is not filled by a job about to be cancelled.
        for scheduler in self._schedulers():
            scheduler.cancel_queued()
        if self._grace is None or self._grace_over:
            for scheduler in self._schedulers():
                scheduler.cancel_all_running()
        else:
            self._start_grace()

    def _start_grace(self) -> None:
        # Counted from the first `aclose`, so an escalation never extends it.
        if self._grace is not None and self._grace_timer is None:
            self._grace_timer = self._dispatcher.timers.call_at(
                self._close_began + self._grace, self._end_grace
            )

    def _end_grace(self) -> None:
        self._grace_over = True
        if self._state == "draining":
            self._escalate()  # a drain that ran out of time is cancel-pending from here on
        else:
            self._escalate_close()  # already cancelling: the period was all that held it
