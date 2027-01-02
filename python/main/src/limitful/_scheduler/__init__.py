"""The scheduler engine behind every controller. Read this before building on it.

Parts
-----
- `Dispatcher` (one per controller): the clock, the timers, the shared gates and
  the pump. It starts the jobs of every `Scheduler` attached to it.
- `Scheduler` (one per queue): the bounded queue, the waiting room, the stage
  timeouts and each job's lifecycle. Events carry its `source` and `group`.
- `ControllerResource`: drain, cancel-pending and `graceful_shutdown_period`
  over all the schedulers a controller owns.
- `QueueController`: `wrap`, the advisory queries and submission for a
  controller with one queue.

Job states
----------
    SUBMITTED -> WAITING -> QUEUED -> RESERVED -> RUNNING -> FINISHED
                           RESERVED -> QUEUED        (`unreserve`)
Every state but FINISHED may also go straight there; RUNNING only when the work
has really ended. A job the library cancels while running stays RUNNING, holding
its capacity, until then. Its callers are answered at once.

Gates
-----
A `Gate` is one limit. `check` is pure and answers `None` (granted) or
`Blocked(until)`; `commit` takes the capacity; `release` runs when the work has
ended; `cancel` undoes a commit that never launched; `earliest_start` gives a
lower bound, or `None`. To add a limit, write a gate and pass it in
`gates=`. `Blocked(until=t)` makes the dispatcher arm one wake-up timer for the
earliest such time. After changing a gate from outside (a new limit), call
`Dispatcher.pump()`; capacity the scheduler itself gives back needs nothing.

The pump
--------
Synchronous, never nested, run after every state change. Among the schedulers
whose head job their own gates grant, it takes the one with the oldest turn (every
queued job earns its scheduler one, see `_ready`), then asks the shared gates. If
they refuse, it stops: a costlier head is never skipped. Then it admits waiting
callers into free places and repeats.

Sharing a gate
--------------
Give the shared gate to one `Dispatcher(clock, gates=[shared])` and attach every
`Scheduler` to that dispatcher, each with its own `gates=`. Remove an idle one
with `Dispatcher.detach`.

Answered is not released
------------------------
`job.done` answers the CALLER. It says nothing about capacity: after an execution
timeout or a shutdown cancellation it is set while the work is still unwinding and
still holds every gate. Capacity returns job by job through `Gate.release`, and a
queue's owner learns that nothing is left from `Scheduler.on_idle` (or `idle`).

Cost of a pump
--------------
A scheduler tells its dispatcher where it stands (`Dispatcher.track`) after every
job that moves. The scheduler's own pumps (`Dispatcher.pump_changed`) look only at
those that moved and at the top of a heap of turns, so a start costs O(log K) for
K busy schedulers. One refused by its own gates is parked until it moves, one of
those gates gets a slot back, or `Blocked.until` passes. `pump()` looks at every
queued scheduler again. Attached but idle schedulers cost nothing.

Starting is two steps
---------------------
By default a reserved job launches at once. A `Scheduler(starter=...)` receives
it instead and calls `launch` or `unreserve` later, for a claim that must be
awaited. Timeouts, cancellation and shutdown still apply while it is RESERVED,
and `launch` then returns False.

Other seams
-----------
`Execution` is how a job's work runs (`TaskExecution` is the owned task; work in
the caller's own task sets `cancellable_by_shutdown = False`). `Scheduler.submit`
takes `on_dequeue` and `Scheduler.refuse` rejects, both for deduplication.
`Scheduler.join` counts callers and cancels only when the last one leaves, for
call coalescing.

Surfaces over a scheduler
-------------------------
Each is handed the `Scheduler` to use, so it serves one queue or many: `CallerSlot`
(`slot()`), `MapScope` (`map`) and `wrapped_calls` (what one `wrap` does with its
`deduplicate_by` or `share_job_by`).
"""

from ._dispatcher import Dispatcher
from ._execution import TaskExecution
from ._gates import TIME_SLACK, Blocked, ConcurrencyGate, Gate, Request
from ._jobs import CancelReason, Execution, Finished, Job, JobState
from ._lifecycle import ControllerResource
from ._map import MapScope, require_max_pending
from ._scheduler import Query, Scheduler
from ._settings import QueueSettings, queue_settings
from ._sharing import WrappedCalls, wrapped_calls
from ._slot import SLOT_TASK_NAME, CallerExecution, CallerSlot
from ._surface import Decorator, QueueController, require_function, task_name_of

__all__ = [
    "SLOT_TASK_NAME",
    "TIME_SLACK",
    "Blocked",
    "CallerExecution",
    "CallerSlot",
    "CancelReason",
    "ConcurrencyGate",
    "ControllerResource",
    "Decorator",
    "Dispatcher",
    "Execution",
    "Finished",
    "Gate",
    "Job",
    "JobState",
    "MapScope",
    "Query",
    "QueueController",
    "QueueSettings",
    "Request",
    "Scheduler",
    "TaskExecution",
    "WrappedCalls",
    "queue_settings",
    "require_function",
    "require_max_pending",
    "task_name_of",
    "wrapped_calls",
]
