# AsyncAccumulator

Collects single items into batches, calls your function once per batch, and gives
every caller its own result.

```ts
type Lookup = Readonly<{ userId: string }>;

const users = createAsyncAccumulator(
  async (lookups: readonly Lookup[]) => {
    const found = await repository.loadMany(lookups.map((it) => it.userId));
    return found.map((user) => ({ ok: true, value: user }) as const);
  },
  { maxBatchSize: 100, accumulationInterval: milliseconds(20) },
);

const result = await users.submit({ userId: "42" });
if (result.ok) render(result.value);
else report(result.error);
```

The function gets an array of items and returns an array with one
[`Result`](./controller.md#results-and-promises) per item, in the same order.
`submit()` returns a `LimitfulPromise`, like every Limitful call.

The language-neutral rules are in
[AsyncAccumulator](../../utilities/async-accumulator.md) and
[WeightedAsyncAccumulator](../../utilities/weighted-async-accumulator.md).

## When a batch starts

- The first item after a quiet time opens a window of `accumulationInterval`.
- The batch starts when it is full or when the window ends.
- While all batch slots are busy, items gather. The next batch then starts as soon
  as a slot is free, without a new window.

`maxConcurrentBatches` sets the number of slots. It defaults to 1.

Nothing runs while the accumulator is empty.

## Let single items fail

```ts
type NewRow = Readonly<{ id: string; text: string }>;
type Rejected = Readonly<{ type: "rejected"; reason: string }>;

const rows = createAsyncAccumulator(
  async (batch: readonly NewRow[]): Promise<Result<string, Rejected>[]> => {
    const replies = await database.insertMany(batch);
    return replies.map(({ id, problem }) =>
      problem === undefined
        ? { ok: true, value: id }
        : { ok: false, error: { type: "rejected", reason: problem } },
    );
  },
  { maxBatchSize: 500, accumulationInterval: milliseconds(50) },
);

const result = await rows.submit({ id: "a", text: "hello" });
if (!result.ok && result.error.type === "task-failed") {
  console.warn(result.error.cause.reason);
}
```

An error that your function returns for an item reaches only that item's caller,
as `{ type: "task-failed", cause }`.

If the function throws, every item of the batch fails with `batch-failed`. If it
does not return one usable result per item, every item fails with
`batch-contract-violated`.

## Limit batches by weight

Pass `weight` to fill batches by tokens, bytes or another measure.

```ts
type Passage = Readonly<{ text: string }>;

const embeddings = createAsyncAccumulator(
  async (passages: readonly Passage[]) =>
    (await provider.embed(passages.map((it) => it.text))).map(
      (vector) => ({ ok: true, value: vector }) as const,
    ),
  {
    weight: ({ text }) => countTokens(text),
    maxBatchWeight: 8_000,
    maxBatchSize: 100,
    accumulationInterval: milliseconds(20),
  },
);

const vector = await embeddings.submit({ text: "hello" }).orThrow();
```

- A batch never weighs more than `maxBatchWeight`. An item that does not fit opens
  the next batch. That one starts at once if a slot is free, even if it is small.
  Items are never split.
- `maxBatchSize` is optional here. With both limits, the one reached first closes
  the batch.
- `weight` runs once per item, when you submit it. It must return a whole number
  of at least 1. Otherwise that item fails with `invalid-weight`.
- An item heavier than a whole batch fails with `item-too-heavy`. With
  `overMax: { type: "run-alone" }` it gets a batch of its own instead. That is the
  only batch that may exceed the limit.

## Match results by key

If results come back in another order, match them by key.

```ts
type Lookup = Readonly<{ userId: string }>;
type NotFound = Readonly<{ type: "not-found"; userId: string }>;

const users = createAsyncAccumulator(
  (lookups: readonly Lookup[]): Promise<Result<User, NotFound>[]> =>
    repository.findMany(lookups),
  {
    maxBatchSize: 100,
    accumulationInterval: milliseconds(20),
    correlation: {
      type: "keyed",
      inputKey: (lookup) => lookup.userId,
      outputKey: (user) => user.id,
      errorKey: (error) => error.userId,
    },
  },
);
```

- `errorKey` is needed if your function returns failures for single items.
- Items with the same key may share one result, or get one each.
- A missing, unknown or surplus key fails the whole batch.

By position, which is the default, too few or too many results fail the whole
batch. With `{ type: "positional", mismatch: "fail-missing" }`, too few results
fail only the items at the end that have none. They get
`batch-contract-violated`.

## Flush

`flush()` sends what is queued without waiting for more. It resolves when every
item submitted so far has its result.

```ts
const log = createAsyncAccumulator(writeLines, {
  maxBatchSize: 1_000,
  accumulationInterval: seconds(5),
});

void log.submit({ line: "started" });
await log.flush().orThrow();
```

The results go to the callers of `submit()`, also the failed ones. `flush()`
itself fails only with `flush-cancelled`, if you pass a `signal` and it aborts.
The batches then keep running.

While all batch slots are busy, there is nothing to send yet. Items that arrive
before a slot is free may still join the same batch.

Never await `flush()` or `close()` inside the batch function. They wait for it to
end, so neither would.

## Request context

A batch holds items of several callers, so it belongs to none of them. The batch
function and `compensate` run in the
[async context](./controller.md#request-context) in which the accumulator was
created, never in that of a caller. So a transaction, tenant or trace that a library
keeps in an `AsyncLocalStorage` is not there. Put what the function needs into each
item, for example `{ row, requestId }`.

Create accumulators outside of request handling, for example when your program starts.
One created inside a request keeps the context of that request for as long as it lives,
and every batch runs in it.

`weight` runs in `submit()`, so in the context of its caller.

## Limit or retry the batches

```ts
const databaseLimit = createRateController({ concurrency: 4 });

const log = createAsyncAccumulator(withRetry(writeLines), {
  maxBatchSize: 1_000,
  accumulationInterval: seconds(1),
  maxConcurrentBatches: 4,
  controller: databaseLimit,
});
```

With `controller`, every batch is one job of that controller. The accumulator
borrows it and never closes it. If the controller refuses a batch, its items fail
with `batch-failed`, and the `cause` says why. The same happens if it stops a
running batch, for example because of its own `executionTimeout`.

A batch that fails as a whole is a failed job for the controller, so it counts in its
events and for an [adaptive policy](./adaptive-capacity-policy.md). A batch whose
items fail one by one is a success. To tell failures apart, look into the
`task-threw` error:

```ts
const databaseLimit = createRateController({
  concurrency: 4,
  adaptive: createDefaultOverclockPolicy({
    nominal: 2,
    classify: (outcome) => {
      if (outcome.ok) return { type: "success" };
      if (outcome.error.type !== "task-threw") return { type: "ignore" };
      const thrown = outcome.error.cause;
      return thrown instanceof LimitfulException &&
        isTooManyRequests(thrown.cause)
        ? { type: "throttled" }
        : { type: "ignore" };
    },
  }),
});
```

The exception holds the error of the batch in `error`, and what your function threw in
`cause`.

`withRetry` around the batch function, as above, repeats the whole batch if the
function throws. All attempts are one job of the controller. That job keeps its slot
while it waits between two attempts, and a start-rate limit sees only the first one.

Put the retry there and not into a `controller` of your own. A batch runs once per
job, so a controller that repeats the job only gets the same failure again.

## Timeouts and cancellation

| What happens | The caller | The batch |
| --- | --- | --- |
| `signal` aborts or `queueWaitTimeout` passes in the queue | Gets its outcome at once | Never contains the item |
| `signal` aborts after the batch started | Gets `cancelled` at once | Goes on |
| `itemExecutionTimeout` passes, counted from the start of the batch | Gets `timed-out` at once, stage `execution` | Goes on |
| `batchExecutionTimeout` passes | All callers get `timed-out` at once, stage `batch-execution` | Its signal aborts |
| The `controller` stops the batch | All callers get `batch-failed` at once | Its signal aborts |

One caller can never stop a batch that others wait for. A batch keeps its slot
until the function has really ended.

Your function is called one microtask after its batch has started. If every caller has
gone by then, it is not called, and neither is `compensate`. The callers still get an
outcome of a started batch, such as `cancelled` with stage `executing`.

When the signal of a batch aborts, its `reason` is a `LimitfulException`. The `error`
in it is a `BatchStoppedError`: `{ type: "batch-stopped", batchId, by }`.

| `by` | What stopped the batch |
| --- | --- |
| `batch-timeout` | `batchExecutionTimeout` passed |
| `shutdown` | The accumulator closed |
| `controller` | The controller answered before the batch had ended |

If the controller aborts the batch itself, for example because of its own
`executionTimeout`, you get the controller's error instead, such as `timed-out`.

### Clean up after abandoned items

Work may have happened although its caller has given up. `compensate` lets you
undo it.

```ts
const orders = createAsyncAccumulator(placeOrders, {
  maxBatchSize: 50,
  accumulationInterval: milliseconds(100),
  batchExecutionTimeout: seconds(10),
  compensate: async ({ items }) => {
    for (const { input, result } of items) {
      if (result === undefined || result.ok) await cancelOrder(input.orderId);
    }
  },
});
```

It runs once per batch, after the function has really ended, and only if callers
got their outcome before that: they cancelled, they timed out, or the batch was
stopped. It receives:

| Field | Meaning |
| --- | --- |
| `batchId` | The batch, as in the events |
| `items` | The items of those callers, each with `jobId`, `input` and `result` |
| `interruptedBy` | What stopped the whole batch: `batch-timeout`, `shutdown` or `controller`. Otherwise `undefined` |
| `error` | Why the batch failed in the end, or `undefined` if it did not |

`result` is the late result, or `undefined` if the batch failed. The work may or may
not have happened, so undoing it must be safe in both cases.

If `compensate` throws, you get a `compensation-failed` event. It is not retried.
Never await `close()` inside it, because `close()` waits for it.

## Shutdown

```ts
const log = createAsyncAccumulator(writeLines, {
  maxBatchSize: 1_000,
  accumulationInterval: seconds(1),
  gracefulShutdownPeriod: seconds(10),
});

await log.close().orThrow();
```

- `drain`, the default, sends what is queued and waits for all batches, without a
  `gracefulShutdownPeriod` for as long as they take.
- `cancel-pending` cancels queued items. Running batches see their signal abort,
  at once or when the `gracefulShutdownPeriod` ends.
- When the period of a drain ends, queued items are cancelled and running batches
  are stopped. All their callers get `cancelled`.
- Both wait for `compensate`.

After `close()`, `submit()` fails with `controller-closed`.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `accumulationInterval` | **required** | How long the first item waits for others |
| `maxBatchSize` | **required**, unless you set `weight` | The most items per batch |
| `weight`, `maxBatchWeight` | none | See [weights](#limit-batches-by-weight). Set both or neither |
| `overMax` | `{ type: "reject" }` | See [weights](#limit-batches-by-weight) |
| `maxConcurrentBatches` | 1 | Batches that may run at the same time |
| `maxQueued` | 1024 | Items whose batch has not started, also if a `controller` holds it back |
| `overflow` | `{ type: "reject" }` | As for [controllers](./controller.md#queue-and-admission) |
| `queueWaitTimeout` | none | The longest wait for a batch |
| `itemExecutionTimeout` | none | See [timeouts](#timeouts-and-cancellation) |
| `batchExecutionTimeout` | none | See [timeouts](#timeouts-and-cancellation) |
| `correlation` | `{ type: "positional" }` | See [keys](#match-results-by-key) |
| `compensate` | none | See [cleaning up](#clean-up-after-abandoned-items) |
| `controller` | none | See [limits](#limit-or-retry-the-batches) |

Also `gracefulShutdownPeriod`, `clock`, `onWarning` and `onListenerError`, as for
[controllers](./controller.md#options-every-controller-takes). `executionTimeout` is
refused. Use one of the two timeouts in the table.

`submit()` accepts an `id` and a `signal`.

### Warnings

Some settings work but probably do not do what you want. Read
`accumulator.warnings`, or pass `onWarning`:

| Code | Meaning |
| --- | --- |
| `queue-below-batch-size` | `maxQueued` is below `maxBatchSize`, so the queue is full before a batch is |
| `queue-wait-within-interval` | `queueWaitTimeout` is not above `accumulationInterval`, so items can time out before their batch starts |
| `unbounded-waiting` | As for [controllers](./controller.md#warnings) |

## Snapshot and events

`snapshot()` has `queued`, `queuedWeight`, `waitingForQueue`, `inFlightBatches`,
`state` and `totals`. `inFlightBatches` counts only batches that have started. Items
in a batch that the `controller` holds back are still `queued`. `subscribe()`
delivers:

| Event | When |
| --- | --- |
| `item-queued`, `item-rejected`, `item-finished` | An item enters, is refused, or has its outcome |
| `batch-started` | A batch starts, with its `size`, `weight` and `trigger` |
| `batch-finished` | The batch function has really ended, or was [not called after all](#timeouts-and-cancellation) |
| `compensation-failed` | `compensate` threw |
| `accumulator-state-changed` | The accumulator starts or finishes closing |

The `trigger` says what closed the batch:

| `trigger` | Meaning |
| --- | --- |
| `size`, `weight` | The batch was full |
| `interval` | `accumulationInterval` passed |
| `backlog` | The items had been waiting for a free batch slot |
| `flush` | `flush()` was called |
| `shutdown` | The accumulator was closing |
