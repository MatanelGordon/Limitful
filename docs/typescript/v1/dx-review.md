# Developer experience review: what became of it

The TypeScript design was reviewed before it was built. This page lists what
happened to each finding. The full review is in the Git history of this file.

| Finding | Outcome |
| --- | --- |
| Separate `wrap` and `wrapResult`, so that API responses stay intact | Shipped ([choosing a wrapper](./controller.md#choosing-a-wrapper)) |
| Nobody can tell a task's own error from Limitful's | [D-258](../../decisions.md#d-258-typescript-wrapresult-envelopes-the-tasks-returned-error): `{ type: "task-failed", cause }` |
| A call to a rate controller accepts `cost` | Does not compile, and is refused at run time |
| A grouped controller accepts inputs without the routing fields | Does not compile |
| One operation for a whole collection | [D-259](../../decisions.md#d-259-typescript-wrapped-functions-offer-map): `map` on the wrapped function. No `controller.map` or `mapControlled` |
| Show which controller to choose | In the [README](./README.md#which-utility-do-i-need) |
| Cancellation during retry must be terminal | Shipped ([errors](./retry-decorator.md#errors)) |
| Keyed batches cannot match failed items | `errorKey` ([match results by key](./async-accumulator.md#match-results-by-key)) |
| The adaptive example raises the limit above the ceiling | [D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings): the controller's number is the ceiling |
| `await using` for controllers | Not in v1. Call `close()` |
| Convert neverthrow tasks with a `fromResult` function | Open, with the `@limitful/neverthrow` package |
