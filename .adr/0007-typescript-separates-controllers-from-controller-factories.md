# Separate TypeScript controllers from controller factories

**Status:** superseded by ADR-0013

Each TypeScript rate or throughput policy exposes two factory-created resource
classes because binding one function and sharing limits across many functions
are different ownership models. A `*Controller` captures one function and
exposes `run(input)`; a `*ControllerFactory` owns one scheduling core and exposes
`wrap(function)` for many functions that share its limits. No object exposes
both operations, which removes the ambiguous choice between `run` and `wrap`.

This supersedes the method ownership and arity portion of ADR-0006 while keeping
its requirement that controlled functions use one readonly object input.

## Constraints this creates

- `create*Controller(work, options)` is the only way to obtain a controller;
  users do not call `new`.
- `create*ControllerFactory(options)` is the only way to obtain a controller
  factory; users do not call `new`.
- A controller is permanently bound to one function and cannot wrap another.
- Every wrapper created by one factory shares its queue, scheduling budget,
  observability state, and shutdown lifecycle.
- `run` receives one object input and `wrap` receives one function.
- Per-invocation metadata and execution context need a later explicit design;
  they cannot add a second argument or pollute the application input.
