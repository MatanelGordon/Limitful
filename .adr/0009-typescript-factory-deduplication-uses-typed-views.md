# Configure TypeScript factory deduplication through typed views

**Status:** superseded by ADR-0013

TypeScript controller factories configure queued-job deduplication through an
immutable typed view: `factory.withDeduplication<Input>(selector).wrap(work)`.
The explicit input type is intentional because the selector appears before the
wrapped function and TypeScript therefore has no later argument available for
contextual typing at that call site. The view shares the original factory's
queue, budget, observability, and lifecycle; it is configuration, not a second
controller.

One-function controllers instead place `deduplicateBy` in their generic creator
options, where the preceding work function supplies the input type. This keeps
`run(input)` and `wrap(function)` at one argument as required by ADR-0007.

## Constraints this creates

- `withDeduplication` takes one synchronous key-selector function and returns a
  view whose `wrap` method still takes exactly one function.
- The typed view exposes wrapping, not a second snapshot, shutdown method, or
  scheduling core.
- A view typed for `Input` may wrap tasks whose input extends `Input`.
- Factory examples show the explicit generic rather than relying on fragile
  inference from an unannotated selector parameter.
- The selector returns an exact string key; Limitful does not automatically hash
  or serialize arbitrary input objects.
- This ADR chooses the TypeScript attachment point only. The canonical
  queued-only lifetime from D-184 and its unresolved in-flight behavior remain
  unchanged.
