# TypeScript controllers are reusable function wrappers

**Status:** accepted

TypeScript exposes one creator-produced `*Controller` resource per scheduling
policy. `create*Controller(options)` returns a controller whose `wrap(task,
options?)` method may wrap one function or many heterogeneous functions; every
wrapper shares that controller's queue, budget, events, snapshot,
synchronization scope, and lifecycle. A returned controlled function is called
as `controlled(input, callOptions?)`. There is no TypeScript
`*ControllerFactory`, direct `run(input)` operation, public constructor, or
inheritance contract.

This supersedes ADR-0007, ADR-0008, ADR-0009, the method-ownership portion of
ADR-0006, and the controller/factory consequence of ADR-0011. It does not change
the C# controller/factory design.

## Why

One stateful scheduling resource already represents the shared limit. Making a
simple user bind one function at creation and an advanced user create a different
factory type duplicates the same lifecycle and forces users to choose between
`run` and `wrap`. A single wrapper-oriented resource gives both users one mental
model and follows ordinary JavaScript higher-order-function composition.

## Constraints this creates

- Application input remains exactly one readonly object; primitive and
  positional application arguments require an explicit adapter.
- `wrap` accepts the task and optional wrapper configuration. The returned
  function accepts application input and optional per-call Limitful metadata.
- A task may opt into a second `TaskContext` callback parameter containing the
  effective abort signal; that context is not application input.
- Deduplication configuration belongs to the individual wrapper and is
  namespaced so unrelated wrappers do not collide by default.
- Resource construction remains creator-only. Implementations may use classes
  internally, but users do not call `new`.
- Portable lifecycle uses idempotent `close(options?)`; closing the controller
  covers every function it wrapped.
