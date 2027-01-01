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
   reserved and running work; `child.close()` releases an idle child.
2. Resolve the key: `resolve_dynamic_key(group_by, args, kwargs, source=...)`
   for a wrapped call, `dynamic_key(group, source=...)` for `group=`.
3. Submit: `job = table.submit(key, clock.now(), lambda child: child.put(...))`.
   The lambda must be synchronous and leave the child busy before it returns,
   so that nothing can evict it in between. Await the job outside the table.
4. Each time a job of the group ends, however it ends:
   `table.observe(key, clock.now())` (a done callback on the job does this).
5. After `submit`, `observe` and `expire`, re-arm the one timer:
   `at = table.next_expiry()`; `None` means no timer.
6. When it fires: `table.expire(clock.now())`.

The table emits `GroupCreated`, `GroupEvicted` and `GroupCapacityReached`. The
controller emits `JobRejected` for `GroupCapacityReachedError`
("group-capacity-reached") and `GroupResolutionError`
("group-resolution-failed").

Shutdown: check the controller's own state before step 2. In `_begin_close`
call `table.close()` and close the schedulers of `table.children()`; cancel the
timer. Once all work has ended, call `table.dispose()`.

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
