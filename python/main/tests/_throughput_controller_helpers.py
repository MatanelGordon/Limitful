"""Jobs that note when they start, and the leak check of a throughput controller."""

from limitful import ThroughputController
from limitful.testing import ManualClock


class Starts:
    """A user function that records, from inside, when each call ran."""

    def __init__(self, clock: ManualClock) -> None:
        self.clock = clock
        self.log: list[tuple[str, float]] = []

    async def job(self, name: str) -> str:
        self.log.append((name, self.clock.now()))
        return name

    @property
    def names(self) -> list[str]:
        return [name for name, _ in self.log]

    @property
    def times(self) -> list[float]:
        return [at for _, at in self.log]


def assert_nothing_left(controller: ThroughputController, clock: ManualClock) -> None:
    """No job, no timer, and no spend the gate still keeps for a job."""
    snapshot = controller.snapshot()
    assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (0, 0, 0)
    assert clock.pending_timers == 0
    assert controller._gate._held == {}
