"""A start costs about the same however many queues are busy behind a shared gate.

Counted, not timed: how often a queue is asked for its head and how often a gate is
asked. Technical rows, so no case ids.
"""

from functools import partial

import pytest
from _core_helpers import Bench, Rig, clean_loop  # noqa: F401

from limitful._scheduler import Blocked, ConcurrencyGate, Job, Request, Scheduler
from limitful.testing import ManualClock, settle

CEILING = 10


class CountingGate(ConcurrencyGate):
    asked = 0

    def check(self, request: Request, now: float) -> Blocked | None:
        CountingGate.asked += 1
        return super().check(request, now)


@pytest.mark.parametrize("keys", [200, 2000])
async def test_work_per_job_does_not_grow_with_the_number_of_busy_queues(
    keys: int, clock: ManualClock, monkeypatch: pytest.MonkeyPatch
) -> None:
    looked = [0]
    candidate = Scheduler.candidate

    def counted(self: Scheduler, now: float) -> Job | None:
        looked[0] += 1
        return candidate(self, now)

    monkeypatch.setattr(Scheduler, "candidate", counted)
    CountingGate.asked = 0
    rig = Rig(clock, CountingGate(CEILING))
    bench = Bench()
    for key in range(keys):
        rig.submit(rig.scheduler(str(key), CountingGate(1)), partial(bench.job, str(key)))
    await settle()
    assert len(bench.started) == CEILING
    bench.release_all()
    await rig.close()
    assert bench.started == [str(key) for key in range(keys)]  # turns stay in arrival order
    assert looked[0] <= 10 * keys  # about 7 each; a scan of every queue is about keys each
    assert CountingGate.asked <= 10 * keys


async def test_a_queue_blocked_by_its_own_gate_starts_when_that_gate_is_released(
    clock: ManualClock,
) -> None:
    """One gate may serve two queues that share no dispatcher gate."""
    own = ConcurrencyGate(1)
    rig = Rig(clock)
    one = rig.scheduler("one", own)
    two = rig.scheduler("two", own)
    bench = Bench()
    rig.submit(one, partial(bench.job, "a"))
    rig.submit(two, partial(bench.job, "b"))
    await settle()
    assert bench.started == ["a"]
    bench.release("a")
    await settle()
    assert bench.started == ["a", "b"]
    bench.release_all()
    await rig.close()
