# Shared controller abstraction

> [TypeScript v1](./README.md) follows
> the [shared controller contract](../../subsystems/controller-contract.md).

One controller owns a bounded queue, scheduling state, subscriptions, and
lifecycle. Every function registered on it shares the same budget.

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 256,
});

const read = controller.wrap(readRecord);
const write = controller.wrap(writeRecord);
```

There is no `*ControllerFactory`, no public base class, no subclassing contract,
and no direct `new RateController()` construction. The implementation may use a
class privately; the supported extension points are functions and structural
interfaces.

## Results and promises

A controlled call returns a native promise with one additional method.
Await it normally to inspect a result. Call `orThrow()` on the promise to
handle failure with `try/catch`, or on the settled result to get the value
immediately. All three paths observe the same submission.

| Expression | Type | On failure |
| --- | --- | --- |
| `loadUser(input)` | `LimitfulPromise<User>` | Fulfills with a failed result |
| `await pending` | `LimitfulResult<User>` | `{ ok: false, error, orThrow }` |
| `result.orThrow()` | `User` | Throws `LimitfulException` synchronously |
| `pending.orThrow()` | `Promise<User>` | Returns a separate rejected promise |
| `await loadUser(input).orThrow()` | `User` | Throws `LimitfulException` at the await |

Here `pending` is the direct return value of `loadUser(input)` and `result`
is its settled value. Repeated reads neither resubmit the task nor change
the original promise. A successful void operation unwraps to `undefined`.

```ts
export type Result<T, E extends object> =
  | Readonly<{ ok: true; value: T }>
  | Readonly<{ ok: false; error: E }>;

export type LimitfulResult<T, E extends object = LimitfulError> =
  Result<T, E> & Readonly<{ orThrow(): T }>;

export type LimitfulPromise<T, E extends object = LimitfulError> =
  Promise<LimitfulResult<T, E>> & Readonly<{ orThrow(): Promise<T> }>;

export class LimitfulException<E extends object = LimitfulError> extends Error {
  readonly error: E;

  constructor(error: E) {
    super("The Limitful operation failed");
    this.name = "LimitfulException";
    this.error = error;
  }
}
```

The exception retains the exact error object, including `cause` for a
`task-threw` error. A catch variable starts as `unknown`. Check
`instanceof LimitfulException` and narrow the payload before using any
domain-specific fields. The result path keeps the inferred error union.

```ts
try {
  const user = await loadUser({ userId: "42" }).orThrow();
  render(user);
} catch (error) {
  if (!(error instanceof LimitfulException)) throw error;
  report(error.error);
}
```

Only Limitful's own returned promise has the extra method. Leave
`Promise.prototype`, user promises, and user result objects untouched.
A new promise produced by `.then()`, `Promise.all()`, or an `async` forwarding
function has the ordinary promise API. Return the pending call directly
from a non-async forwarding function to preserve `.orThrow()`. After an
ordinary await, the settled result still has its own method.

## Core types

```ts
declare const durationBrand: unique symbol;

export type Duration = number & {
  readonly [durationBrand]: "Duration";
};

export declare const milliseconds: (value: number) => Duration;
export declare const seconds: (value: number) => Duration;
export declare const minutes: (value: number) => Duration;

export type Awaitable<Value> = Value | PromiseLike<Value>;

export type TaskContext = Readonly<{
  jobId: string;
  signal: AbortSignal;
}>;

export type Task<Input extends object, Value> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Value>;

export type ResultTask<Input extends object, Value, Failure extends object> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Result<Value, Failure>>;
```

A task that only declares `(input) => ...` remains assignable; JavaScript simply
ignores the extra context parameter. Code opts into cooperative cancellation by
declaring the second parameter:

```ts
const load = controller.wrap(
  async ({ userId }: Readonly<{ userId: string }>, { signal }: TaskContext) =>
    api.loadUser(userId, { signal }),
);
```

This deliberately distinguishes the **one application argument** from execution
context. The application input must be an object. The returned controlled
function may additionally receive one optional object of scheduling metadata.

```ts
export type CallOptions = Readonly<{
  id?: string;
  signal?: AbortSignal;
  priority?: number;
  cost?: number;
  startDeadline?: StartDeadline;
}>;

export type ControlledFunction<
  Input extends object,
  Value,
  Failure extends object,
> = (
  input: Readonly<Input>,
  options?: CallOptions,
) => LimitfulPromise<Value, Failure>;

export type WrapOptions<Input extends object> = Readonly<{
  name?: string;
  deduplicateBy?: (input: Readonly<Input>) => string;
}>;
```

Both registration methods take a task and optional wrapper configuration.
The returned function takes application input and optional call metadata.

## Controller resource

Concrete controllers specialize `Snapshot`, `Event`, and controller-specific
options, while sharing this capability shape:

```ts
export interface Controller<
  Snapshot,
  Event extends Readonly<{ type: string }>,
> {
  wrap<Input extends object, Value>(
    task: Task<Input, Value>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Value, LimitfulError>;

  wrapResult<Input extends object, Value, E extends object>(
    task: ResultTask<Input, Value, E>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Value, E | LimitfulError>;

  canStartNow(options?: AdmissionOptions): boolean;
  estimateStart(options?: AdmissionOptions): StartEstimate;
  snapshot(): Snapshot;
  subscribe(listener: (event: Event) => void): () => void;
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}
```

### Choosing a wrapper

Both methods register work lazily on the same controller. Only calling the
returned function submits a job.

- `wrap` treats every fulfilled value as data. A vendor response with an
  `ok` field and a request ID stays intact, even when `ok` is false.
- `wrapResult` accepts a plain `Result<T, E>` or a promise of one. The task
  supplies only the data fields. The caller receives a single
  `LimitfulResult<T, E | LimitfulError>`. A returned error keeps its identity.
  Use this method for an already controlled function as well.

```ts
type Missing = Readonly<{ type: "not-found"; id: string }>;

async function findUser(
  { userId }: Readonly<{ userId: string }>,
): Promise<Result<User, Missing>> {
  const user = await repository.find(userId);
  return user
    ? { ok: true, value: user }
    : { ok: false, error: { type: "not-found", id: userId } };
}

const lookup = controller.wrapResult(findUser);
const result = await lookup({ userId: "42" });
if (result.ok) render(result.value);
else if (result.error.type === "not-found") showMissing(result.error.id);
else report(result.error);
```

The shared advisory and lifecycle inputs are values as well:

```ts
export type AdmissionOptions = Readonly<{
  priority?: number;
  cost?: number;
  startDeadline?: StartDeadline;
}>;

export type StartEstimate =
  | Readonly<{ type: "now" }>
  | Readonly<{
      type: "at";
      startsIn: Duration;
      basis: "computed" | "statistical";
    }>
  | Readonly<{ type: "unknown" }>;

export type CloseOptions = Readonly<{
  mode: "drain" | "cancel-pending";
  signal?: AbortSignal;
}>;
```

## Error model

Expected operational failures are readonly discriminated values:

```ts
export type LimitfulError =
  | Readonly<{ type: "queue-full"; jobId: string }>
  | Readonly<{ type: "waiting-room-full"; jobId: string }>
  | Readonly<{ type: "deadline-unreachable"; jobId: string }>
  | Readonly<{
      type: "timed-out";
      stage: "pre-admission" | "queue-wait" | "execution";
      jobId: string;
    }>
  | Readonly<{
      type: "cancelled";
      stage: "pre-admission" | "queued" | "executing";
      jobId: string;
    }>
  | Readonly<{ type: "already-queued"; jobId: string; key: string }>
  | Readonly<{ type: "invalid-call-options"; jobId: string; reason: string }>
  | Readonly<{ type: "controller-closed"; jobId: string }>
  | Readonly<{ type: "task-threw"; jobId: string; cause: unknown }>;
```

- Invalid creator configuration throws synchronously because it is a programmer
  error and no usable resource exists.
- Queue pressure, deadlines, cancellation, timeouts, and task failure are
  recoverable runtime outcomes and therefore values.
- JavaScript may throw anything, so a thrown/rejected task has `cause: unknown`.
- A task registered with `wrapResult` can return a domain error. The controlled
  function exposes `DomainError | LimitfulError`. Both wrappers turn thrown
  exceptions and promise rejections into `task-threw`, even for non-Error causes.
- Failure, including cancellation, timeout, overflow, and calls after closure,
  fulfills the original promise with `ok: false`. Only the derived
  `.orThrow()` promise rejects.
- Successful values are unconstrained and may be primitives.

The optional `@limitful/neverthrow` adapter converts between the core
result and neverthrow's `Result` or `ResultAsync`. Neither form of
`orThrow()` requires the adapter.

```ts
import { asResultAsync } from "@limitful/neverthrow";

const safeLoad = asResultAsync(load);

safeLoad({ userId: "user-42" })
  .map((user) => user.name)
  .mapErr((error) => audit(error));
```

## Queue and admission

Pending jobs live in a private bounded deque. Enabling priority changes the
selection structure to a small, fixed set of FIFO bands; it does not expose a
mutable array. Callers waiting to enter a full queue live in a separate bounded
waiting room.

There is no queue sampling loop:

1. Submission either enters immediately, fails, or registers one waiting
   continuation.
2. Completion, cancellation, timeout, close, or a distributed-state change
   performs a state transition.
3. That transition schedules one queue drain in a microtask if a drain is not
   already scheduled.
4. A throughput controller additionally arms at most one timer for the next
   time-derived eligibility.

This avoids both busy polling and one interval per queued item.

```ts
export type Overflow =
  Readonly<{ type: "reject" }> | Readonly<{ type: "wait"; maxWaiting: number }>;

export type CommonControllerOptions = Readonly<{
  maxQueued: number;
  overflow?: Overflow;
  queueWaitTimeout?: Duration;
  executionTimeout?: Duration;
  clock?: Clock;
  synchronization?: SynchronizationScope;
}>;
```

`maxQueued` defaults to 1024, and to 32 for a dynamic group's child ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)).
Examples state it when the number matters to the scenario. The queue can never
become unbounded silently. `overflow: { type: "wait" }` must provide `maxWaiting`.

## Cancellation and execution timeout

The controller combines the caller signal, execution-timeout signal, and
controller-close signal into the task context. Cancellation has different
physical and logical effects depending on stage:

| Stage             | Caller outcome                   | Physical work                                                |
| ----------------- | -------------------------------- | ------------------------------------------------------------ |
| Before admission  | Cancelled immediately            | Never queued                                                 |
| Queued            | Removed/tombstoned and cancelled | Guaranteed never to start                                    |
| Executing         | Cancelled immediately            | Receives an aborted signal and may continue if it ignores it |
| Execution timeout | Timed out immediately            | Receives an aborted signal and may continue if it ignores it |

An executing job continues to occupy its concurrency slot until its promise
settles. Releasing the slot when only the caller has timed out would let the
controller exceed its real in-flight ceiling.

## Deduplication and idempotency

`deduplicateBy` identifies equivalent **queued** work. It runs once at
submission, synchronously, before enqueueing:

```ts
const createInvoice = controller.wrap(issueInvoice, {
  deduplicateBy: (input) => input.idempotencyKey,
});
```

The selector returns a stable string identity. Limitful does not hash arbitrary
objects and does not call `JSON.stringify`: property ordering, omitted values,
class instances, cyclic objects, and secrets make implicit object hashing unsafe.

Queue deduplication is not operation idempotency. It prevents a second queued
copy; it does not prove that an earlier call did not reach an external service.
Applications still pass their idempotency key to that service. Distributed
claims use a separate internal stable claim ID described in
[synchronization-provider.md](./synchronization-provider.md).

## Lifecycle

```ts
await controller.close({ mode: "drain" }).orThrow();
```

Closing is idempotent. New calls immediately return a `controller-closed`
failure in either mode. Drain keeps normal admission rules, starts valid
queued work, and waits for actual running
promises. Cancel-pending settles queued calls as cancelled and waits for already
running promises. A cancel-pending close during a drain escalates it: calls
still queued settle as cancelled and running promises finish. A drain close
after cancel-pending changes nothing ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)). An optional close signal may
stop waiting, but it cannot make still-running JavaScript disappear.

An implementation may expose `Symbol.asyncDispose` as a convenience when the
target runtime supports explicit resource management. `close` remains the
portable primary contract.

## Composition rule

Decorators read inside out:

```ts
const resilient = withRetry(controller.wrap(callApi), retryOptions);
```

Each retry attempt calls the controlled function again, so it re-enters the
queue and holds no slot during backoff. Reversing the order keeps a slot around
the entire retry operation and is usually wrong:

```ts
const slotHoldingRetry = controller.wrapResult(withRetry(callApi, retryOptions));
```

The library documents composition order rather than trying to hide it behind an
inheritance graph.
