# TypeScript developer experience review

The shared controller can limit several functions without changing how the
first one is called. [D-239](../../decisions.md#d-239-typescript-results-and-promises-expose-orthrow)
settles which values Limitful interprets and how callers opt into exceptions.
The main remaining question is how to distinguish identical error types from
two sources.

This review covers the [TypeScript design](./README.md). I checked selected
declarations with TypeScript 7.0.2 in strict mode, using stand-ins
for unrelated types. The [TypeScript package](../../../typescript/main/README.md)
is still a scaffold. The [executable example](./_dx-harness/check.sh) checks
the result contract separately from the proposed extensions below.

## Priorities before implementation

1. **Keep the controller names.** Use the established meanings of
   `RateController` and `ThroughputController` throughout the guides.
2. **Keep the choice of wrapper separate from the choice to throw.** Both
   `wrap` and `wrapResult` deliver safe results. Consider the proposed error
   tags in §2 before publishing the error union.
3. **Check the types against real calls** before adding conveniences. Page
   layout and heading changes can follow.

Changing the error representation in §2 would revise D-239.
For that proposal and other proposed API changes, follow
[How to change a documented behavior](../../README.md#how-to-change-a-documented-behavior).
Record a new [decision](../../decisions.md) and mark replaced decisions
superseded with forward links. Update the owning document, the case IDs in
the [test matrix](../../testing.md#test-matrix), and affected implementations.

## 1. Start with a function the caller already has

The [quick start](./README.md#one-call-two-ways-to-handle-failure) uses an existing `fetchUser`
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

## 2. Make result handling explicit and preserve the error source

### Which return values should Limitful interpret?

The [wrapper choice](./controller.md#choosing-a-wrapper) now belongs to the caller.
Consider a vendor that returns this payload.

```ts
type ApiResponse =
  | { ok: true; value: User; requestId: string }
  | { ok: false; error: ApiError; requestId: string };
```

The old overloads inferred `User` as the success value and lost `requestId`.
With the accepted TypeScript names, `wrap` leaves the full response intact.
Only `wrapResult` interprets the task's returned success and failure fields.

```ts
const fetchReply = controller.wrap(fetchVendorReply); // preserves ApiResponse
const charge = controller.wrapResult(chargeCard);     // reads Result<T, E>
```

[C# RateLimiter](../../../csharp/Limitful.Core/RateLimiter.cs) makes a similar
distinction under [D-224](../../decisions.md#d-224-c-has-one-function-shape-per-entry-point-and-typed-expected-failures).
TypeScript names the method after the task's return type. Both methods share
the queue and budget from [D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers).

### Who reported the failure?

The current `E | LimitfulError` union lets both a vendor and Limitful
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
  | Readonly<{ source: "limitful"; failure: LimitfulError }>;
```

This mirrors [C# Expected and Library](../../../csharp/Limitful.Core/Outcomes.cs).
This is a **proposal**. The accepted `wrapResult` still returns the flat
error union. If adopted, `charge` would instead deliver
`LimitfulResult<Value, ControlledError<E>>`. Returned failures would take
the domain branch. Queue pressure, timeouts, and rejected work would take
the Limitful branch. Preserve tags when composing layers so an inner
timeout cannot be mistaken for an application error.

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
| [withRetry](./retry-decorator.md#proposed-shape) now includes cancellation in the failure union for plain tasks. | Keep cancellation terminal during backoff. Preserve [D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry) by checking for library cancellation before classification. |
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
as an outer `LimitfulResult` failure under [D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values).
On success, `uploads.value` holds the ordered item outcomes.

## 6. Show callers how to handle failures

The [payments example](./rate-controller.md#advanced-user-shared-concurrency)
checks each settled result. `Promise.all` can fulfill even when both payments
fail. If the caller prefers to stop on the first failure, use `.orThrow()`
on each pending call before combining them. This does not cancel other work.

```ts
const receipts = await Promise.all([
  charge(payment).orThrow(),
  refund(otherPayment).orThrow(),
]);
```

### Opting into exceptions

The [result contract](./controller.md#results-and-promises) gives the same
choice before and after awaiting. A direct call returns a `LimitfulPromise`.
Its `.orThrow()` returns a regular promise that rejects on failure. On a
settled `LimitfulResult`, the method returns the value or throws immediately.

```ts
const pending = loadUser({ userId: "42" });
const result = await pending;
const user = result.orThrow();
const sameUser = await pending.orThrow();
```

Both forms preserve the error in `LimitfulException.error`. Throwing is
local to that read. The original result remains available to other consumers,
and the task runs once. No separate throwing wrapper is needed.

### Adapting neverthrow

Keep conversion in [@limitful/neverthrow](./README.md#proposed-package-boundaries).
`fromResult` adapts a task returning `Result` or `ResultAsync` to a
`ResultTask`. [asResultAsync](./controller.md#error-model) adapts a
`ControlledFunction` to a function returning `ResultAsync`.

```ts
const task = fromResult(findUser);
const lookup = controller.wrapResult(task);
const lookupResult = asResultAsync(lookup);
const result = await lookupResult({ userId: "42" });
```

Keep `E extends object` under [ADR-0015](../../../.adr/0015-typescript-results-and-promises.md).
Have `fromResult` preserve object errors and box primitive errors such as
`err("not found")` as `{ type: "primitive-error", value: "not found" }`.
`asResultAsync` should read the safe promise directly. Using `orThrow()`
inside the adapter would turn a typed failure into an exception unnecessarily.

## 7. Correct examples and outdated references

- **C# names.** The [comparison table](./README.md#naming-comparison-with-c)
  lists `RateControllerFactory`. [D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters)
  and the [C# implementation](../../../csharp/Limitful.Core/README.md) use
  [RateController](../../../csharp/Limitful.Core/RateController.cs) for one
  operation and `RateLimiter` for a shared budget.
- **TypeScript status.** Treat the [factory comparison](./README.md#previous-proposal-versus-typescript-v1)
  and [older draft](../draft/README.md) as history. Keep the [technical tests](../../testing.md#technical-tests)
  aligned with D-237 and D-239.
- **Adaptive capacity.** The [example](./adaptive-capacity-policy.md#simple-user-opt-in-preset)
  suggests raising concurrency from 20 to 30. Show a policy operating within
  the hard ceiling under [D-167](../../decisions.md#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp).
- **First probe reading.** [Creation](./probe.md#simple-user-one-probe)
  schedules the first refresh in a microtask. The updated example distinguishes
  the initial `empty` state from the asynchronous refresh result.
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
- Safe results with opt-in `orThrow()`, discriminated configuration, `AbortSignal`, and
  independently composable `withRetry`.
- Portable, idempotent [close](./controller.md#lifecycle) under D-237. Keep
  `await using` optional where `Symbol.asyncDispose` is supported. Show
  `close({ mode: "drain" })` when callers need to choose shutdown behavior
  and inspect the close outcome.
