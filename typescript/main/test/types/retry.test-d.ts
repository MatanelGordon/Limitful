// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  type ControlledFunction,
  createDeferredRetryQueue,
  createRateController,
  type DeferredRetryQueue,
  type LimitfulError,
  type LimitfulResult,
  type RetryCallOptions,
  type RetryError,
  type TaskContext,
  type TaskThrewError,
  withRetry,
} from "../../src/index.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
const expectType = <_T extends true>(): void => {};
/** What a call of the function resolves to. */
type Outcome<F extends (...args: never) => unknown> = Awaited<ReturnType<F>>;
type Plain<Value> = LimitfulResult<Value, RetryError<TaskThrewError>>;
type Nested<Value> = LimitfulResult<
  Value,
  RetryError<LimitfulError | TaskThrewError>
>;

type Item = Readonly<{ id: number }>;
const controller = createRateController({ concurrency: 1 });
const load = controller.wrap(async ({ id }: Item) => id);
const loadName = controller.wrap(async ({ id }: Item) => String(id));

// Some paths may return a value, and others the result of a controlled function.
const cached = withRetry(async (input: Item) =>
  input.id === 0 ? "cached" : await load(input),
);
expectType<Equal<Outcome<typeof cached>, Nested<"cached" | number>>>();
const either = withRetry(async (input: Item) =>
  input.id === 0 ? await load(input) : await loadName(input),
);
expectType<Equal<Outcome<typeof either>, Nested<number | string>>>();
const eitherPromise = withRetry((input: Item) =>
  input.id === 0 ? load(input) : loadName(input),
);
expectType<Equal<Outcome<typeof eitherPromise>, Nested<number | string>>>();

// A promise made by hand, or only on some paths.
const handMade = withRetry((_: object) => new Promise((resolve) => resolve(1)));
expectType<Equal<Outcome<typeof handMade>, Plain<unknown>>>();
const sometimes = withRetry((_: object) =>
  Math.random() > 0.5 ? Promise.reject(new Error("down")) : Promise.resolve(1),
);
expectType<Equal<Outcome<typeof sometimes>, Plain<number>>>();
const maybeAsync = withRetry((input: Item) =>
  input.id === 0 ? "now" : Promise.resolve(1),
);
expectType<Equal<Outcome<typeof maybeAsync>, Plain<"now" | number>>>();
// oxlint-disable-next-line typescript/no-explicit-any
declare const readAnything: (input: Item) => Promise<any>;
const anything = withRetry(readAnything);
// oxlint-disable-next-line typescript/no-explicit-any
expectType<Equal<Outcome<typeof anything>, Plain<any>>>();

// A generic wrapper keeps the type of the value.
const wrapped = (<T>(task: (input: Item) => Promise<T>) => withRetry(task))(
  async () => 1,
);
expectType<Equal<Outcome<typeof wrapped>, Plain<number>>>();

// A plain result is a value, as with `wrap`.
const plainResult = withRetry((_: Item) => ({ ok: false, error: {} }) as const);
expectType<
  Equal<
    Outcome<typeof plainResult>,
    Plain<{ readonly ok: false; readonly error: {} }>
  >
>();

// The context and the callbacks are typed without annotations.
withRetry((input: Item, { signal }) => load(input, { signal }), {
  classify: (error, { input }) => {
    expectType<Equal<typeof error, LimitfulError | TaskThrewError>>();
    expectType<Equal<typeof input, Item>>();
    return { type: "ignore" };
  },
});
const ready = (_input: Item, { jobId }: TaskContext): string => jobId;
expectType<
  Equal<Outcome<ReturnType<typeof withRetry<Item, string>>>, Plain<string>>
>();
declare const callOptions: RetryCallOptions;
void withRetry(ready)({ id: 1 }, callOptions);

// The deferred queue follows the same rules.
const queue = createDeferredRetryQueue(
  async (input: Item) => (input.id === 0 ? "cached" : await load(input)),
  {
    onFinished: ({ result }) => {
      expectType<Equal<typeof result, Nested<number | "cached">>>();
    },
  },
);
expectType<
  Equal<
    typeof queue,
    DeferredRetryQueue<Item, number | "cached", LimitfulError | TaskThrewError>
  >
>();
const handMadeQueue = createDeferredRetryQueue(
  (_: object) => new Promise((resolve) => resolve(1)),
);
expectType<
  Equal<
    typeof handMadeQueue,
    DeferredRetryQueue<object, unknown, TaskThrewError>
  >
>();

// @ts-expect-error The input is one object, not a primitive.
withRetry(async (id: string) => id);
// @ts-expect-error An option is misspelled.
withRetry(async (_: Item) => 1, { retries: 3 });
// @ts-expect-error A plain number is not a duration.
createDeferredRetryQueue(async (_: Item) => 1, { delay: 5 });

// Controlled functions, also where their types are still open.
const limited = withRetry(load, {
  classify: (error) => {
    expectType<Equal<typeof error, LimitfulError>>();
    return { type: "ignore" };
  },
});
expectType<
  Equal<
    Outcome<typeof limited>,
    LimitfulResult<number, RetryError<LimitfulError>>
  >
>();
void limited({ id: 1 }, { priority: 1 });
export const retryAny = <I extends object, V, E extends object>(
  task: ControlledFunction<I, V, E>,
): ControlledFunction<I, V, RetryError<E>> => withRetry(task);
// A retried function can be retried or queued again, and has no queue either.
const twice = withRetry(maybeAsync);
// @ts-expect-error There is no queue.
void twice({ id: 1 }, { priority: 1 });
expectType<
  Equal<
    ReturnType<typeof createDeferredRetryQueue<typeof load>>,
    DeferredRetryQueue<Item, number, LimitfulError>
  >
>();
// @ts-expect-error An array has a map too.
withRetry([load]);
