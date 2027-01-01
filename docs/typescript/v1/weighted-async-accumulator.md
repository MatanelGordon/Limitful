# WeightedAsyncAccumulator

TypeScript has one accumulator. Pass `weight` and `maxBatchWeight` to
[`createAsyncAccumulator`](./async-accumulator.md#limit-batches-by-weight) to
limit batches by tokens, bytes or any other weight
([D-262](../../decisions.md#d-262-typescript-v1-merges-the-accumulators-and-keeps-adaptive-capacity)).
