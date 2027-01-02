# Use one static routing shape for TypeScript grouped rate control

**Status:** superseded by ADR-0013

TypeScript grouped rate control follows the controller/factory ownership split
from ADR-0007. `GroupedRateController` binds one function and runs one object
input; `GroupedRateControllerFactory` wraps multiple functions that share the
same grouped scheduling core.

A multi-function factory is generic over one common readonly routing-input
shape. Every wrapped function may add fields, but its input must extend that
shape because all wrappers use the same static group predicates. This preserves
strict heterogeneous function typing without adding a group argument to each
call or hiding routing in mutable state.

## Constraints this creates

- Group definitions are a non-empty readonly tuple with string-literal names.
- Groups are fixed at creation and cannot be added, removed, or reconfigured.
- Each group has a required concurrency ceiling; the global ceiling stays
  optional.
- A factory wrapper's input must extend the factory's routing-input object.
- `canStartNowFor(group)` and `estimatedStartAtFor(group)` require a known group
  rather than ambiguously evaluating matchers.
- Dynamic runtime keys remain the responsibility of `DynamicGroupController`.
- The static public name is `GroupedRateController`; its dynamic-key counterpart
  is `DynamicGroupController` under ADR-0011.
