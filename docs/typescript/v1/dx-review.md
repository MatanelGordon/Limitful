# TypeScript developer experience review

Keep the shared controller. A developer can limit one function, then wrap a
second function without changing how the first one is called. The two choices
worth settling before implementation are **which return values Limitful
interprets** and **how a caller identifies who reported a failure**.

This review covers the [TypeScript design](./README.md). I checked selected
declarations with TypeScript 7.0.2 in strict mode, using stand-ins
for unrelated types. The [TypeScript package](../../../typescript/main/README.md)
is still a scaffold. New signatures below are proposals.

## Priorities before implementation

1. **Keep the controller names.** Use the established meanings of
   `RateController` and `ThroughputController` throughout the guides.
2. **Agree on the wrapper names and error type together.** I recommend
   `wrap`, `wrapFallible`, and a tagged `ControlledError` for fallible work.
   Retry, collection helpers, and adapters all depend on that choice.
3. **Check the types against real calls** before adding conveniences. Page
   layout and heading changes can follow.

The wrapper split and error representation in §2 would change the TypeScript
specification. This review leaves the accepted decisions in force. For these
and other proposed API changes, follow
[How to change a documented behavior](../../README.md#how-to-change-a-documented-behavior).
Record a new [decision](../../decisions.md) and mark replaced decisions
superseded with forward links. Update the owning document, the case IDs in
the [test matrix](../../testing.md#test-matrix), and affected implementations.

## 1. Start with a function the caller already has

The [quick start](./README.md#simple-user) teaches inline parameter types
before showing the effect of the limit. Start with an existing `fetchUser`
that accepts `{ userId: string }`. This keeps the one-object input from
[D-217](../../decisions.md#d-217-typescript-controlled-tasks-use-one-object-input)
and lets TypeScript infer the result.

```ts
const controller = createRateController({ concurrency: 8, maxQueued: 100 });
const loadUser = controller.wrap(fetchUser);

const results = await Promise.all(
  userIds.map(userId => loadUser({ userId })),
);

for (const result of results) {
  if (result.ok) render(result.value);
  else report(result.error);
}
```

The ninth call waits while eight are running. The next eligible call starts
when any slot opens. With all eight slots and 100 queue positions occupied,
the next call resolves with `queue-full` under the [default overflow policy](../../decisions.md#d-030-a-full-queue-rejects-immediately-by-default).

Keep `maxQueued` explicit here. The [C# scheduler](../../../csharp/Limitful.Core/RateScheduler.cs)
defaults to 1,024, but [D-003](../../decisions.md#d-003-queues-are-always-bounded)
leaves the portable capacity open.

## 2. Make fallible work explicit and preserve the error source

### Which return values should Limitful interpret?

The [first wrap overload](./controller.md#controller-resource) treats any
matching response as an `Outcome`. Consider a vendor that returns this payload.

```ts
type ApiResponse =
  | { ok: true; value: User; requestId: string }
  | { ok: false; error: ApiError; requestId: string };
```

For a task returning `Promise<ApiResponse>`, the inferred success value is
`User`. Both branches lose access to `requestId`. Overload order cannot tell
the runtime whether the caller wanted to preserve the response.

[C# RateLimiter](../../../csharp/Limitful.Core/RateLimiter.cs) already separates
`Wrap` and `WrapFallible` under [D-224](../../decisions.md#d-224-c-has-one-function-shape-per-entry-point-and-typed-expected-failures).
Use the same distinction on the single TypeScript controller.

```ts
const fetchReply = controller.wrap(fetchVendorReply);    // preserves ApiResponse
const charge = controller.wrapFallible(chargeCard);      // interprets Outcome
```

`wrapOutcome` names the type returned by the task. I prefer
`wrapFallible` because the same name tells C# and TypeScript
callers when to opt in. [D-101](../../decisions.md#d-101-api-surfaces-are-idiomatic-per-language)
allows idiomatic names in each language. The split extends the wrapper surface
in [D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers)
and [ADR-0013](../../../.adr/0013-typescript-controllers-are-reusable-function-wrappers.md)
while preserving one owner for the queue and budget.

### Who reported the failure?

The current `Cause | ControllerError` union lets both a vendor and Limitful
return `{ type: "queue-full", jobId: "42" }`. A caller deciding which queue
to investigate has no reliable way to tell them apart.

- The flat union is concise, but documenting collisions cannot resolve them.
- Reserving `source: "limitful"` on library errors works only if every domain
  payload respects that reservation.
- **Tag both cases outside the payload.** One extra property access lets
  callers narrow the error without reserving application fields.

```ts
type ControlledError<E extends object> =
  | Readonly<{ source: "domain"; failure: E }>
  | Readonly<{ source: "limitful"; failure: ControllerError }>;
```

This mirrors [C# Expected and Library](../../../csharp/Limitful.Core/Outcomes.cs).
Plain `wrap` keeps `ControllerError`. With `wrapFallible`, each call to
`charge` resolves to `Outcome<Value, ControlledError<E>>`. A returned failure
takes the domain branch. Queue pressure, timeouts, and thrown or rejected
work take the Limitful branch. When [composing controllers](../../csharp/v1/controller.md#composing-controllers),
identify previously controlled functions explicitly and preserve the original
tag. Applying `wrapFallible` blindly would relabel an inner timeout as a
domain failure.

Adopting this would revise the flattening rule in
[D-238](../../decisions.md#d-238-typescript-core-uses-structural-outcome-values).
Keep the single structural `Outcome` and object-shaped failures required by
[ADR-0014](../../../.adr/0014-typescript-core-uses-structural-outcomes.md).

## 3. Which controller do I need?

Put this table near the top of the README. [D-001](../../decisions.md#d-001-ratecontroller-limits-by-concurrency-not-by-time-window)
assigns concurrency to `RateController`. [D-165](../../decisions.md#d-165-throughputcontroller-spends-time-credits-atomically-at-launch)
assigns time-based starts to `ThroughputController`. Swapping meanings in
TypeScript would make the same name promise different behavior across bindings.

| What the caller needs | Use |
| --- | --- |
| Eight requests in flight | [RateController](./rate-controller.md) |
| 100 starts per second | [ThroughputController](./throughput-controller.md) |
| A concurrency limit per known plan tier | [GroupedRateController](./grouped-rate-controller.md) |
| One bulk operation for several requests | [AsyncAccumulator](./async-accumulator.md) |

At 100 starts per second, ten-second requests can leave roughly 1,000 calls
in flight. That example explains why the two limits matter.

## 4. Make the types enforce documented behavior

| Compiler finding | Recommendation |
| --- | --- |
| [RateController](./rate-controller.md#proposed-shape) accepts `{ cost: 5 }` despite [D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred). | Exclude `cost` from rate call and admission options. Keep runtime validation for JavaScript. |
| A [grouped controller](./grouped-rate-controller.md#proposed-shape) routing by `tier` accepts `{ orderId }` alone. | Require each wrapped input to include the routing fields. Allow extra task fields. |
| [withRetry](./retry-decorator.md#proposed-shape) accepts a signal for plain tasks but omits cancellation from its failure union. | Include cancellation during backoff. Preserve [D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry) by checking for library cancellation before classification. |
| The [metrics example](./observability.md#simple-metric-collection) passes unhandled events such as `job-queued` to `assertNever`. | Return from the default branch of a partial listener. Reserve `assertNever` for exhaustive switches. |

## 5. Offer one collection operation with two ownership options

Keep the compiler error on `users.map(loadUser)`. It prevents the array index
from silently becoming `CallOptions`. For small lists, show
`users.map(user => loadUser(user))`.

For larger finite collections, make `controller.map` the primary API. It borrows
the controller and shares its budget with other calls. The C# shared overload
takes a bound operation. TypeScript supplies the task alongside the collection
because its controller can wrap many operations.

```ts
const uploads = await controller.map(files, uploadFile, { signal });
```

Offer `mapControlled` only as shorthand for creating a local controller,
calling the same operation, and closing it on every exit path.

```ts
const uploads = await mapControlled(files, uploadFile, {
  concurrency: 8,
  signal,
});
```

Follow the [proposed C# SelectControlled](../../csharp/v1/linq-control.md)
semantics. Bound submissions ahead of completion, refill each free slot
immediately, and return one outcome per item **in input order by default**.
A failed upload leaves other uploads running. Cancelling the collection stops
enumeration, cancels its pending calls, and returns no partial list. Running
work keeps its slots until settlement. A borrowed controller remains usable.

C# proposes a cancelled task. For TypeScript, represent whole-call cancellation
as an outer `Outcome` failure under [D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values).
On success, `uploads.value` holds the ordered item outcomes.

## 6. Show callers how to handle failures

The [payments example](./rate-controller.md#advanced-user-shared-concurrency)
discards both outcomes. `Promise.all` can fulfill even when both operations
fail. With the proposed fallible wrappers, show who should handle each error.

```ts
const results = await Promise.all([charge(payment), refund(otherPayment)]);

for (const result of results) {
  if (result.ok) continue;
  const error = result.error;
  if (error.source === "domain") handlePaymentFailure(error.failure);
  else reportControllerFailure(error.failure);
}
```

### Opting into exceptions

Under D-185, `unwrap(charge)` should return a function that resolves to the
value or throws a proposed `ControlledException` extending `Error`. Its
readonly `error` carries the tagged failure from §2. Put plain controller
failures in the Limitful branch and preserve the original `task-threw` cause.
After `instanceof ControlledException`, callers can check `error.source`.
Applications still need a guard for their specific domain payload.

[C# OrThrow](../../../csharp/Limitful.Core/Outcomes.cs) uses two exceptions,
`LimitfulException` and `ControlledFailureException<TFailure>`. One TypeScript
exception keeps the same distinction through its payload.

### Adapting neverthrow

Keep conversion in [@limitful/neverthrow](./README.md#proposed-package-boundaries).
`fromResult` adapts a task returning `Result` or `ResultAsync` to an
`OutcomeTask`. [asResultAsync](./controller.md#error-model) adapts a
`ControlledFunction` to a function returning `ResultAsync`.

```ts
const task = fromResult(findUser);
const lookup = controller.wrapFallible(task);
const lookupResult = asResultAsync(lookup);
const result = await lookupResult({ userId: "42" });
```

Keep `Failure extends object` under ADR-0014. Have `fromResult` preserve
object errors and box primitives such as `err("not found")` as
`{ type: "primitive-error", value: "not found" }`. Preserve the §2 tag when
converting back. Defer `wrapResult(controller, task)` because it saves one
small conversion and obscures which result type comes back.

D-238 covers expected failures and rejected user tasks. A structural
`ControlledFunction` can still be supplied by application code. Give
`asResultAsync` an explicit fallback for unexpected rejections, such as a
distinct adapter error carrying the original `unknown` cause.

## 7. Correct examples and outdated references

- **C# names.** The [comparison table](./README.md#naming-comparison-with-c)
  lists `RateControllerFactory`. [D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters)
  and the [C# implementation](../../../csharp/Limitful.Core/README.md) use
  [RateController](../../../csharp/Limitful.Core/RateController.cs) for one
  operation and `RateLimiter` for a shared budget.
- **TypeScript status.** The [README](./README.md) is authoritative, yet
  all 14 utility and contract pages say “Competing draft.” Label the
  [factory comparison](./README.md#current-proposal-versus-this-draft) as
  history and align the [technical tests](../../testing.md#technical-tests)
  with D-237. Keep the [older draft](../draft/README.md) clearly separated.
- **Adaptive capacity.** The [example](./adaptive-capacity-policy.md#simple-user-opt-in-preset)
  suggests raising concurrency from 20 to 30. Show a policy operating within
  the hard ceiling under [D-167](../../decisions.md#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp).
- **First probe reading.** [Creation](./probe.md#simple-user-one-probe)
  schedules the first refresh in a microtask. Show `empty` immediately and a
  later read after success.
- **Keyed batches.** [outputKey](./async-accumulator.md#correlation) receives
  only a successful value. Propose `{ key, outcome }` for keyed results in
  both [ordinary](./async-accumulator.md) and [weighted](./weighted-async-accumulator.md)
  batches so reordered failures reach the right caller. Keep
  [positional defaults](../../decisions.md#d-042-outcome-correlation-is-positional-by-default-keyed-is-advanced)
  and [missing-key behavior](../../decisions.md#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default).

## 8. Polish the guides after the API decisions

Replace “Simple user” and “Advanced user” with tasks like “Limit concurrent
uploads” and “Share a budget across services.” Lead with a quick start, then
show configuration, failures, cancellation, and composition. Leave queue
internals and timer ownership for the reference and implementation notes.

## What to keep

- One controller created with `createRateController` can own several wrappers.
- Structural outcomes, discriminated configuration, `AbortSignal`, and
  independently composable `withRetry`.
- Portable, idempotent [close](./controller.md#lifecycle) under D-237. Keep
  `await using` optional where `Symbol.asyncDispose` is supported. Show
  `close({ mode: "drain" })` when callers need to choose shutdown behavior
  and inspect the close outcome.
