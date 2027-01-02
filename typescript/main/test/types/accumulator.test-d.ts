// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  type AccumulatorError,
  type AsyncAccumulator,
  type BatchStoppedError,
  createAsyncAccumulator,
  createGroupedRateController,
  createRateController,
  createThroughputController,
  type LimitfulPromise,
  milliseconds,
  type Result,
  seconds,
  type TaskFailed,
  withRetry,
} from "../../src/index.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
const expectType = <_T extends true>(): void => {};

type Lookup = Readonly<{ userId: string }>;
type User = Readonly<{ userId: string; name: string }>;
type Missing = Readonly<{ type: "not-found"; userId: string }>;

declare const lookUp: (
  inputs: readonly Lookup[],
) => Promise<readonly Result<User, Missing>[]>;

const accumulationInterval = milliseconds(20);
const bounds = { maxBatchSize: 10, accumulationInterval };

const users = createAsyncAccumulator(lookUp, bounds);
expectType<Equal<typeof users, AsyncAccumulator<Lookup, User, Missing>>>();
const pending = users.submit({ userId: "1" });
expectType<
  Equal<
    typeof pending,
    LimitfulPromise<User, TaskFailed<Missing> | AccumulatorError>
  >
>();

// Every callback knows its input and output without annotations.
createAsyncAccumulator(lookUp, {
  accumulationInterval,
  weight: (input) => input.userId.length,
  maxBatchWeight: 100,
  overMax: { type: "run-alone" },
  correlation: {
    type: "keyed",
    inputKey: (input) => input.userId,
    outputKey: (user) => user.userId,
    errorKey: (error) => error.userId,
  },
  compensate: ({ items }) => {
    for (const { input, result } of items) {
      const name: string =
        result?.ok === true ? result.value.name : input.userId;
      name.trim();
    }
  },
});

// Rate and throughput controllers can gate batches.
createAsyncAccumulator(lookUp, {
  ...bounds,
  controller: createRateController({ concurrency: 1 }),
});
createAsyncAccumulator(lookUp, {
  ...bounds,
  controller: createThroughputController({
    limit: 1,
    per: seconds(1),
    strategy: { type: "fixed-window" },
  }),
});
const grouped = createGroupedRateController({
  groupBy: (input: Readonly<{ tier: string }>) =>
    input.tier === "a" ? "a" : "b",
  groups: { a: { concurrency: 1 }, b: { concurrency: 1 } },
});
createAsyncAccumulator(lookUp, {
  ...bounds,
  // @ts-expect-error A grouped controller cannot tell the group of a batch.
  controller: grouped,
});

// The batch function may already be retried or controlled.
const retried = createAsyncAccumulator(withRetry(lookUp), bounds);
expectType<Equal<typeof retried, AsyncAccumulator<Lookup, User, Missing>>>();
createAsyncAccumulator(
  createRateController({ concurrency: 1 }).wrap(lookUp),
  bounds,
);

// @ts-expect-error A batch needs a bound.
createAsyncAccumulator(lookUp, { accumulationInterval });
// @ts-expect-error A weight needs a maximum.
createAsyncAccumulator(lookUp, { accumulationInterval, weight: () => 1 });
// @ts-expect-error A maximum weight needs a weight.
createAsyncAccumulator(lookUp, { ...bounds, maxBatchWeight: 5 });
// @ts-expect-error The batch function returns results, not bare values.
createAsyncAccumulator((inputs: readonly Lookup[]) => inputs, bounds);
// @ts-expect-error The input must match.
void users.submit({ id: 1 });
// @ts-expect-error Batches have no priority.
void users.submit({ userId: "1" }, { priority: 1 });

// Why the signal of a batch aborted.
expectType<
  Equal<BatchStoppedError["by"], "batch-timeout" | "shutdown" | "controller">
>();
