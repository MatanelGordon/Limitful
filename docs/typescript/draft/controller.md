# Shared controller abstraction — TypeScript-native draft

> Competing draft; see [README.md](./README.md). Canonical behavior remains in
> the [shared controller contract](../../subsystems/controller-contract.md).

The public unit is one creator-produced `*Controller`. It owns a bounded queue,
scheduling state, subscriptions, and lifecycle. It can decorate one or many
functions with the same budget.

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

## Core types

The following declarations show the intended shape. Names are draft names, not
implementation code.

```ts
declare const durationBrand: unique symbol;

export type Duration = number & {
  readonly [durationBrand]: "Duration";
};

export declare const milliseconds: (value: number) => Duration;
export declare const seconds: (value: number) => Duration;
export declare const minutes: (value: number) => Duration;

export type Awaitable<Value> = Value | PromiseLike<Value>;

export type Outcome<Value, Failure extends object> =
  | Readonly<{ ok: true; value: Value }>
  | Readonly<{ ok: false; error: Failure }>;

export type TaskContext = Readonly<{
  jobId: string;
  signal: AbortSignal;
}>;

export type Task<Input extends object, Value> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Value>;

export type OutcomeTask<Input extends object, Value, Failure extends object> = (
  input: Readonly<Input>,
  context: TaskContext,
) => Awaitable<Outcome<Value, Failure>>;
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
) => Promise<Outcome<Value, Failure>>;

export type WrapOptions<Input extends object> = Readonly<{
  name?: string;
  deduplicateBy?: (input: Readonly<Input>) => string;
}>;
```

`wrap` itself has at most two arguments: the function and its optional wrapper
configuration. Calling the returned function also has at most two: application
input and optional call configuration.

## Controller resource

Concrete controllers specialize `Snapshot`, `Event`, and controller-specific
options, while sharing this capability shape:

```ts
export interface Controller<
  Snapshot,
  Event extends Readonly<{ type: string }>,
> {
  wrap<Input extends object, Value, Cause extends object>(
    task: OutcomeTask<Input, Value, Cause>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Value, Cause | ControllerError>;

  wrap<Input extends object, Value>(
    task: Task<Input, Value>,
    options?: WrapOptions<Input>,
  ): ControlledFunction<Input, Value, ControllerError>;

  canStartNow(options?: AdmissionOptions): boolean;
  estimateStart(options?: AdmissionOptions): StartEstimate;
  snapshot(): Snapshot;
  subscribe(listener: (event: Event) => void): () => void;
  close(options?: CloseOptions): Promise<Outcome<void, CloseError>>;
}
```

The result-returning overload is declared first so its failure type is flattened
into the controlled outcome. `wrap` is lazy: it returns a function immediately;
no task starts until that function is called.

The same controller may wrap heterogeneous inputs and outputs. Shared state does
not require a common generic parameter on the controller itself.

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
export type ControllerError =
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
- A task that wants a typed domain failure returns `Outcome<Value, DomainError>`;
  the controller adds `ControllerError` to that union.
- Successful values are unconstrained and may be primitives.

The core result is deliberately structural. An optional adapter can expose the
same call as `neverthrow` without making `neverthrow` a dependency of every
controller:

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

`maxQueued` is explicit in examples because the portable default remains open.
Even if a default is later chosen, the implementation can never become
unbounded silently. `overflow: { type: "wait" }` must provide `maxWaiting`.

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
await controller.close({ mode: "drain" });
await controller.close({ mode: "cancel-pending" });
```

Closing is idempotent. Both modes reject new calls immediately. Drain keeps
normal admission rules, starts valid queued work, and waits for actual running
promises. Cancel-pending settles queued calls as cancelled and waits for already
running promises. An optional close signal may stop waiting, but it cannot make
still-running JavaScript disappear.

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
const slotHoldingRetry = controller.wrap(withRetry(callApi, retryOptions));
```

The library documents composition order rather than trying to hide it behind an
inheritance graph.
