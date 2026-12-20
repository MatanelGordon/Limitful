# TypeScript controlled tasks use one object input

**Status:** superseded in part by ADR-0007 and ADR-0013

TypeScript controller tasks use one readonly object input because named fields
are harder to transpose and can evolve without positional overloads. `run` and
`wrap` each take exactly two positional arguments: the task plus a submission or
wrapper-options object. The function returned by `wrap` accepts one object input.

## Constraints this creates

- Primitive and multi-argument task functions require an explicit object adapter.
- `JobOptions` stay separate from application data inside the `run` submission
  object.
- Context-aware work still receives one object, `TaskInvocation`, selected by a
  discriminated `context: "include"` option.
- No later convenience overload may reintroduce positional task arguments.

The detailed surface is recorded in D-217 and
`docs/typescript/v1/controller.md`.

ADR-0007 keeps the one-object task-input constraint and supersedes the method
ownership and arity decision recorded here.
