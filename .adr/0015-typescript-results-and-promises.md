# TypeScript results and promises expose orThrow

**Status:** accepted, supersedes [ADR-0014](./0014-typescript-core-uses-structural-outcomes.md)
and extends [ADR-0013](./0013-typescript-controllers-are-reusable-function-wrappers.md).

Callers can inspect a failure as data or opt into exceptions at the point
of use. Both `result.orThrow()` and `await operation(input).orThrow()` read
the same execution. Preserve the typed error on `LimitfulException.error`.
The ordinary await always delivers a result, even when the task rejects.

Choose the interpretation when registering the task. A vendor response
can have the same fields as a result. `wrap` keeps that response intact,
while `wrapResult` explicitly accepts a structural result. Applications
can return plain objects without implementing Limitful methods.

Only the promise returned by Limitful gains the convenience method. Keep
native promise prototypes and third-party promises untouched. See
[D-239](../docs/decisions.md#d-239-typescript-results-and-promises-expose-orthrow)
and the [TypeScript contract](../docs/typescript/v1/controller.md#results-and-promises).
