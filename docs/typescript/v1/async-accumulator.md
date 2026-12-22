# AsyncAccumulator

> [TypeScript v1](./README.md) follows
> [AsyncAccumulator](../../utilities/async-accumulator.md).

`AsyncAccumulator` accepts individual items, forms bounded batches, invokes one
true batch function per batch, and resolves each submitter with its correlated
item outcome.

TypeScript does not use `ParallelWorkers` underneath. A queue-driven batch pump
starts asynchronous batch calls up to `maxConcurrentBatches` and sleeps only
when there is no work or an accumulation window is open.

## Simple user: positional batch results

```ts
type Lookup = Readonly<{ userId: string }>;

const accumulator = createAsyncAccumulator(
  async (items: readonly Lookup[]) => repository.bulkLoadOutcomes(items),
  {
    maxBatchSize: 100,
    accumulationInterval: milliseconds(20),
    maxQueued: 10_000,
    maxConcurrentBatches: 1,
  },
);

const result = await accumulator.submit({ userId: "user-42" });
if (result.ok) render(result.value);
else report(result.error);
```

The batch function supplies one plain `Result` per item. Each submitter
gets a [LimitfulPromise](./controller.md#results-and-promises) for its own
item. Calling `.orThrow()` on one submission affects only that caller.

The batch function runs once for the whole array. It does not fan out by calling
one function per item. Positional correlation requires the returned outcome
array to have the same length and order as the input array.

## Advanced user: controlled batches and keyed correlation

```ts
const batchController = createRateController({
  concurrency: 4,
  maxQueued: 100,
});

const accumulator = createAsyncAccumulator(bulkLoadUsers, {
  maxBatchSize: 500,
  accumulationInterval: milliseconds(50),
  maxQueued: 50_000,
  maxConcurrentBatches: 4,
  correlation: {
    type: "keyed",
    inputKey: (input) => input.userId,
    outputKey: (output) => output.userId,
  },
  queueWaitTimeout: seconds(2),
  itemExecutionTimeout: seconds(5),
  batchExecutionTimeout: seconds(10),
  controller: batchController,
  compensate: async (context) => reconcilePartialBatch(context),
  clock,
});

const unsubscribe = accumulator.subscribe((event) => telemetry.accept(event));

const flushed = await accumulator.flush();
const closed = await accumulator.close({ mode: "drain" });
unsubscribe();
flushed.orThrow();
closed.orThrow();
```

The optional controller is borrowed and gates each true batch invocation. It is
not closed by the accumulator. Wrapping `accumulator.submit` separately controls
individual submissions and changes how batches form.

## Proposed shape

```ts
export type BatchContext = Readonly<{
  batchId: string;
  signal: AbortSignal;
}>;

export type BatchFunction<
  Input extends object,
  Value,
  Failure extends object,
> = (
  inputs: readonly Readonly<Input>[],
  context: BatchContext,
) => Awaitable<readonly Result<Value, Failure>[]>;

export type AsyncAccumulatorOptions<Input extends object, Value> = Readonly<{
  maxBatchSize: number;
  accumulationInterval: Duration;
  maxQueued: number;
  maxConcurrentBatches?: number;
  overflow?: Overflow;
  queueWaitTimeout?: Duration;
  itemExecutionTimeout?: Duration;
  batchExecutionTimeout?: Duration;
  correlation?: Correlation<Input, Value>;
  compensate?: Compensation<Input, Value>;
  controller?: Controller<unknown, Readonly<{ type: string }>>;
  clock?: Clock;
}>;

export interface AsyncAccumulator<
  Input extends object,
  Value,
  Failure extends object,
> {
  submit(
    input: Readonly<Input>,
    options?: Readonly<{ signal?: AbortSignal; id?: string }>,
  ): LimitfulPromise<Value, Failure | AccumulatorError>;

  flush(): LimitfulPromise<void, FlushError>;
  snapshot(): AccumulatorSnapshot;
  subscribe(listener: (event: AccumulatorEvent) => void): () => void;
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}

export declare const createAsyncAccumulator: <
  Input extends object,
  Value,
  Failure extends object,
>(
  batch: BatchFunction<Input, Value, Failure>,
  options: AsyncAccumulatorOptions<Input, Value>,
) => AsyncAccumulator<Input, Value, Failure>;
```

The creator has two arguments: the behavior and its configuration. The returned
resource has explicit operations; it is not a callable object with hidden
methods.

## Event-driven batching

1. When idle, the first accepted item starts the full accumulation window.
2. More items append synchronously until size closes the batch or the one window
   timer expires.
3. A closed batch enters a ready queue.
4. The pump starts ready batches while
   `inFlightBatches < maxConcurrentBatches`.
5. Completion schedules the pump again if ready work remains.

There is no fixed cadence, polling loop, or long-lived worker. While backlog
remains, batches start as soon as capacity is available. When empty, the
accumulator owns no running interval.

## Correlation

```ts
type Correlation<Input extends object, Value> =
  | Readonly<{ type: "positional"; mismatch?: "fail-batch" | "fail-missing" }>
  | Readonly<{
      type: "keyed";
      inputKey: (input: Readonly<Input>) => string;
      outputKey: (value: Value) => string;
    }>;
```

Positional correlation is the default. By default, too few or too many results
fail the entire batch as a contract violation. A thrown/rejected batch function
fails every still-pending item in that batch.

Key functions are explicit; the library does not hash arbitrary inputs or
outputs. Duplicate, missing, or unknown returned keys are contract errors unless
a later accepted policy says otherwise.

## Timeout and cancellation stages

| Stage                 | Effect                                                                              |
| --------------------- | ----------------------------------------------------------------------------------- |
| Queue wait            | Remove/tombstone the item; it never enters a later batch                            |
| Per-item execution    | Settle that caller and discard its eventual value; never abort a shared batch       |
| Batch execution       | Settle every pending caller for that batch and abort the batch signal cooperatively |
| Instance close/cancel | Abort every running batch signal and settle queued items as cancelled               |

After an execution timeout, an underlying batch promise may still run. Its
in-flight batch capacity remains occupied until physical settlement.

## Flush

`flush()` closes the current partial batch, starts as many full batches as the
bounds require, and waits for all batches included by that barrier. Empty flush
is a no-op. Concurrent flush calls targeting the same boundary coalesce.

Drain close performs a final flush. Cancel-pending close never invokes a batch
for still-queued items.
