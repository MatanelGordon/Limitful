"""A fake queued job and the two calls the dispatcher makes on a gate."""

from dataclasses import dataclass

from limitful._throughput import Blocked, Gate


@dataclass(eq=False)
class Job:
    """What a gate may see of a queued job; compared by identity, like the real one."""

    cost: int = 1
    priority: int = 0
    start_by: float | None = None


def start(gate: Gate, now: float, cost: int = 1) -> Blocked | None:
    """Check and, when granted, commit, as the pump does."""
    job = Job(cost)
    blocked = gate.check(job, now)
    if blocked is None:
        gate.commit(job, now)
    return blocked


def commit(gate: Gate, now: float, cost: int = 1) -> Job:
    """Start a job that must be granted and hand it back for release or cancel."""
    job = Job(cost)
    assert gate.check(job, now) is None
    gate.commit(job, now)
    return job


def greedy_starts(gate: Gate, costs: list[int], now: float = 0.0) -> list[tuple[float, int]]:
    """Start `costs` in order, jumping to each `until`, as the dispatcher's timer would."""
    starts: list[tuple[float, int]] = []
    for cost in costs:
        while (blocked := start(gate, now, cost)) is not None:
            assert blocked.until is not None and blocked.until > now
            now = blocked.until
        starts.append((now, cost))
    return starts
