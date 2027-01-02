"""The time limits of a throughput controller, written as scheduler gates.

`build_gate` returns the one gate a controller hands to its scheduler. The gates
are plain synchronous objects: no tasks, timers or clock. Time arrives as `now`.

Time rule, the same for every limit: `now` is read to the nearest nanosecond,
and a boundary no more than 1 ns ahead has arrived. So a job asking exactly at
a window edge starts, and a float sum that lands just short of an edge counts as
the edge. Where the clock's float is coarser than 1 ns (beyond about 100 days),
the tolerance is one float step. Boundaries, credits and tokens are integers, so
nothing drifts. Rounding of a wait is always up.

Credits are spent by `commit`. `release` gives nothing back. `cancel` (a commit
that never launched) gives back what the limit has not already replaced. After
`update` or `adjust_quota`, pump the dispatcher.

A gate needs no controller: give `check` and `commit` a `cost`, a `priority`
and a `now` that does not go backwards. Follow every `commit` with `release` or
`cancel`, or the gate keeps the request. All state is private to the instance:
`update` carries it over, and nothing exports it to another one.
"""

from .._scheduler import Blocked, Gate, Request
from ._bucket import TokenBucketGate
from ._meter import ThroughputGate, ThroughputReading, build_gate
from ._pacing import PacingGate
from ._quota import QuotaGate, QuotaSnapshot
from ._windows import FixedWindowGate, SlidingWindowGate

__all__ = [
    "Blocked",
    "FixedWindowGate",
    "Gate",
    "PacingGate",
    "QuotaGate",
    "QuotaSnapshot",
    "Request",
    "SlidingWindowGate",
    "ThroughputGate",
    "ThroughputReading",
    "TokenBucketGate",
    "build_gate",
]
