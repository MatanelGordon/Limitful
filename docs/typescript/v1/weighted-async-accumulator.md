# WeightedAsyncAccumulator

> [TypeScript v1](./README.md). Read
> [AsyncAccumulator](./async-accumulator.md) first. Canonical semantics remain in
> [WeightedAsyncAccumulator](../../utilities/weighted-async-accumulator.md).

This utility closes batches against a weight budget instead of, or in addition
to, an item-count budget. An item is never split.

## Simple user: strict weight bound

```ts
type EmbedInput = Readonly<{ text: string }>;

const accumulator = createWeightedAsyncAccumulator(embedBatch, {
  weight: (input) => countTokens(input.text),
  maxBatchWeight: 8_000,
  overMax: { type: "reject" },
  accumulationInterval: milliseconds(20),
  maxQueued: 10_000,
});

const embedding = await accumulator.submit({ text }).orThrow();
```

An overweight submission under `reject` normally fulfills with a failed
[LimitfulResult](./controller.md#results-and-promises). This caller opts
into an exception by using `.orThrow()`.

The synchronous `weight` function runs exactly once at submission. Its validated
result is stored in the private job envelope and never recomputed during batch
formation.

## Advanced user: combined bounds

```ts
const accumulator = createWeightedAsyncAccumulator(uploadBatch, {
  weight: (input) => input.bytes.byteLength,
  maxBatchWeight: 5_000_000,
  maxBatchSize: 100,
  overMax: { type: "run-alone" },
  accumulationInterval: milliseconds(50),
  maxQueued: 20_000,
  maxConcurrentBatches: 3,
  correlation: {
    type: "keyed",
    inputKey: (input) => input.id,
    outputKey: (output) => output.id,
  },
});
```

Whichever bound would be reached first closes the batch. In `run-alone` mode, a
single item heavier than the maximum forms a one-item batch; this is the only
permitted overshoot.

## Proposed shape

```ts
export type OverMaxPolicy =
  Readonly<{ type: "reject" }> | Readonly<{ type: "run-alone" }>;

export type WeightedAccumulatorOptions<Input extends object, Value> = Omit<
  AsyncAccumulatorOptions<Input, Value>,
  "maxBatchSize"
> &
  Readonly<{
    weight: (input: Readonly<Input>) => number;
    maxBatchWeight: number;
    maxBatchSize?: number;
    overMax: OverMaxPolicy;
  }>;

export declare const createWeightedAsyncAccumulator: <
  Input extends object,
  Value,
  Failure extends object,
>(
  batch: BatchFunction<Input, Value, Failure>,
  options: WeightedAccumulatorOptions<Input, Value>,
) => AsyncAccumulator<Input, Value, Failure>;
```

The returned operational interface is the same as `AsyncAccumulator`; callers
do not need a second resource hierarchy.

## Atomic admission in JavaScript

JavaScript's event loop removes the need for a thread mutex only if the critical
section contains no `await`. The pump performs this sequence synchronously:

```text
peek -> read cached weight -> check budget -> commit to batch -> remove
```

It invokes no user function and awaits nothing until after the selected items
have been removed and the batch is immutable. This prevents two re-entrant pump
continuations from claiming the same item. The batch function then runs outside
that transition.

An item that does not fit remains first for the next batch; cancellation and
queue-wait timeout continue to apply while it is carried over.

## Invalid weight behavior

The creator validates `maxBatchWeight`. Each computed item weight must be a
finite positive integer. A throwing selector or invalid result fails that
submission before it enters the queue. This draft chooses fail-fast item
rejection because an admitted item with unusable weight could never satisfy the
batch invariant; the portable spec must accept that choice before adoption.
