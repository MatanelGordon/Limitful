"""What the grouped controllers share that needs no scheduler.

How a controller uses this
--------------------------
Static groups (`GroupedRateController`):

- constructor: `self._groups = static_groups(groups, default_group=default_group)`;
- `wrap`: `require_group_by(group_by)`;
- each call: `name = route_static(group_by(*args, **kwargs), self._groups,
  default_group=..., source=self.name)`, or `route_static(group, ...)` for
  `group=`. A raising `group_by` propagates unchanged. Catch
  `UnmatchedGroupError` only to emit `JobRejected(reason="unmatched-group")`.

`share_job_by` keys are per wrapper (D-244): do not add the group to them.

Dynamic groups (`DynamicGroupController`):

1. Build one `GroupTable` with `source=self.name` and `hub=self._hub`.
   `create_child(key, config)` builds the child and refuses, by raising, any
   option of `config` it cannot enforce. `child.idle` covers waiting, queued,
   reserved and running work, and work still unwinding; `child.close()` releases
   an idle child.
2. Resolve the key: `resolve_dynamic_key(group_by, args, kwargs, source=...)`
   for a wrapped call, `dynamic_key(group, source=...)` for `group=`.
3. Submit: `job = table.submit(key, clock.now(), lambda child: child.put(...))`.
   The lambda must be synchronous, leave the child busy before it returns, so
   that nothing can evict it in between, and return nothing awaitable (the job,
   not its future). Await the job outside the table.
4. Call `table.observe(key, clock.now())` when the child has really become idle:
   its capacity is released. Wire it to the scheduler's `on_idle` callback.
   Never wire it to a job's `done` future: on an execution timeout or a shutdown
   the caller is answered at once while the job is still unwinding (D-248), so
   the child is still busy then and nothing would report its end.
5. Re-arm the one timer from `at = table.next_expiry()` (`None` means no timer)
   after every `submit`, also when it raises (in a `finally`: a refused
   submission can create, evict or find an idle group), and after every
   `observe` and `expire`.
6. When it fires: `table.expire(clock.now())`.

Report every end. A group whose `observe` was missed is found only by looking
again, which each refusal at the limit and each `expire` do for 8 unlisted
groups, in rotation. Below the limit, with no other group waiting to expire,
`next_expiry()` is `None`, no timer runs and nothing looks: the group stays, and
only `max_active_groups` bounds how many do. At the limit, one stuck group among
N busy ones takes up to about N/8 refusals to be found, and can be evicted one
time to live after that.

The table emits `GroupCreated`, `GroupEvicted` and `GroupCapacityReached`. The
controller emits `JobRejected` for `GroupCapacityReachedError`
("group-capacity-reached") and `GroupResolutionError`
("group-resolution-failed"). A child that raises from `close` is reported to the
loop's exception handler by the table, except from `dispose`.

Shutdown: check the controller's own state before step 2. In `_begin_close`
call `table.close()` and close the schedulers of `table.children()`; cancel the
timer. Once all work has ended, call `table.dispose()`. It closes every child and
then raises the first failure to close, so do it last or in a `finally`. It may
be called while a group is being configured: that submission then fails with
`ControllerClosedError`. Let `_wait_closed` yield once (`await
asyncio.sleep(0)`) before it looks at the work: with an eager task factory a
`GroupCreated` listener that starts `aclose` runs it inside the submission,
where `dispose` still sees live work.

Advisory queries must not create a group: use `table.can_admit(key, now)` and
`table.get(key)`.
"""

from ._config import Group, GroupConfig
from ._resolve import (
    dynamic_key,
    require_group_by,
    resolve_dynamic_key,
    route_static,
    static_groups,
)
from ._table import DynamicSnapshot, GroupChild, GroupTable

__all__ = [
    "DynamicSnapshot",
    "Group",
    "GroupChild",
    "GroupConfig",
    "GroupTable",
    "dynamic_key",
    "require_group_by",
    "resolve_dynamic_key",
    "route_static",
    "static_groups",
]
