// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  createProbe,
  createProbeScheduler,
  createRateController,
  exponentialBackoffPolicy,
  type LimitfulError,
  milliseconds,
  type Probe,
  type ProbeContext,
  type ProbeFailure,
  type ProbeOptions,
  type ProbeReadError,
  type ProbeValue,
  seconds,
} from "../../src/index.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
declare const use: (value: unknown) => void;
const expectType = <_T extends true>(): void => {};

// The value is inferred from the read function, awaited or not.
const health = createProbe(
  async ({ signal }) => ({ aborted: signal.aborted, load: 0.5 }),
  { every: seconds(5) },
);
expectType<Equal<typeof health, Probe<{ aborted: boolean; load: number }>>>();
const constant = createProbe(() => 1, { every: seconds(5) });
expectType<Equal<typeof constant, Probe<number>>>();

// So it is when the function makes its promise by hand, or only some paths do.
const handMade = createProbe(() => new Promise((resolve) => resolve(1)), {
  every: seconds(5),
});
expectType<Equal<typeof handMade, Probe<unknown>>>();
const typed = createProbe(
  ({ signal }) =>
    new Promise<number>((resolve) => {
      if (!signal.aborted) resolve(1);
    }),
  {
    every: seconds(5),
    classify: (failure) => ({
      type: failure.type === "timed-out" ? "ignore" : "throttled",
    }),
  },
);
expectType<Equal<typeof typed, Probe<number>>>();
const sometimes = createProbe(
  () =>
    Math.random() > 0.5
      ? Promise.reject(new Error("down"))
      : Promise.resolve(1),
  { every: seconds(5) },
);
expectType<Equal<typeof sometimes, Probe<number>>>();
// oxlint-disable-next-line typescript/no-explicit-any
declare const readAnything: () => Promise<any>;
const anything = createProbe(readAnything, { every: seconds(5) });
// oxlint-disable-next-line typescript/no-explicit-any
expectType<Equal<typeof anything, Probe<any>>>();
const given = createProbe<number>(async () => 1, { every: seconds(5) });
expectType<Equal<typeof given, Probe<number>>>();
const wrapped = (<T>(read: () => Promise<T>) =>
  createProbe(read, { every: seconds(5) }))(async () => 1);
expectType<Equal<typeof wrapped, Probe<number>>>();

const neverReads = createProbe(
  () => {
    throw new Error("down");
  },
  { every: seconds(5) },
);
expectType<Equal<typeof neverReads, Probe<never>>>();

// A generic helper may promise a probe of what its function returns.
const watch = <T>(read: (context: ProbeContext) => Promise<T>): Probe<T> =>
  createProbe(read, {
    every: seconds(5),
    classify: (failure) => ({
      type: failure.type === "timed-out" ? "ignore" : "throttled",
    }),
  });
expectType<Equal<ReturnType<typeof watch<number>>, Probe<number>>>();
const watchWith = <T extends object>(
  read: () => Promise<T>,
  options: ProbeOptions,
): Probe<T | null> =>
  createProbe(async ({ signal }) => (signal.aborted ? null : read()), options);
use(watchWith);

// It may also take controlled functions apart, as createProbe itself does.
const watchAny = <Returned>(
  read: () => Promise<Returned>,
  options: Omit<ProbeOptions<ProbeFailure<Returned>>, "every">,
): Probe<ProbeValue<Returned>, ProbeFailure<Returned>> =>
  createProbe(read, { ...options, every: seconds(5) });

// Options can be shared between probes.
const shared: ProbeOptions = { every: seconds(5), attempts: 2 };
const sharing = createProbe(async () => 1, shared);
expectType<Equal<typeof sharing, Probe<number>>>();

// A value can only be read after checking that there is one.
const current = health.current();
// @ts-expect-error There may be no value yet.
use(current.value);
if (current.type === "value") {
  expectType<Equal<typeof current.value.load, number>>();
}
const load = (await health.refresh().orThrow()).load;
expectType<Equal<typeof load, number>>();

// The result of a controlled function is taken apart, and its errors are known.
const controller = createRateController({ concurrency: 1 });
const fetchQuota = controller.wrap(async (_: { key: string }) => 10);
for (const quota of [
  createProbe(({ signal }) => fetchQuota({ key: "a" }, { signal }), {
    every: seconds(5),
    classify: (failure) => ({
      type: failure.type === "queue-full" ? "overloaded" : "transient-failure",
    }),
  }),
  createProbe(async () => fetchQuota({ key: "a" }), { every: seconds(5) }),
  createProbe(() => fetchQuota({ key: "a" }), { every: seconds(5) }),
]) {
  expectType<
    Equal<typeof quota, Probe<number, LimitfulError | ProbeReadError>>
  >();
}

const helped = watchAny(async () => fetchQuota({ key: "a" }), {});
expectType<
  Equal<typeof helped, Probe<number, LimitfulError | ProbeReadError>>
>();
const withShared = createProbe(() => fetchQuota({ key: "a" }), shared);
const withSharedValue = await withShared.refresh().orThrow();
expectType<Equal<typeof withSharedValue, number>>();
const sharedForControlled: ProbeOptions<LimitfulError | ProbeReadError> = {
  every: seconds(5),
};
const quota = createProbe(() => fetchQuota({ key: "a" }), sharedForControlled);
expectType<
  Equal<typeof quota, Probe<number, LimitfulError | ProbeReadError>>
>();

// Events narrow by type.
health.subscribe((event) => {
  if (event.type === "updated") use(event.value.load);
  if (event.type === "attempt-failed" && event.error.type === "task-threw") {
    use(event.error.cause);
  }
  // @ts-expect-error A closed event has no value.
  if (event.type === "closed") use(event.value);
});

// Every option.
createProbe(() => 1, {
  every: seconds(5),
  freshFor: seconds(15),
  timeout: seconds(4),
  attemptTimeout: seconds(1),
  attempts: 2,
  backoff: exponentialBackoffPolicy({
    base: milliseconds(50),
    max: seconds(1),
    jitter: true,
  }),
  classify: (_failure, { attempt }) => ({
    type: attempt > 1 ? "ignore" : "throttled",
  }),
  maxEvery: seconds(60),
  jitter: 0.1,
  historyCapacity: 3,
  scheduler: createProbeScheduler({ maxConcurrentRefreshes: 8 }),
  onListenerError: () => {},
});

// @ts-expect-error The interval is required.
createProbe(() => 1, {});
// @ts-expect-error A plain number has no unit.
createProbe(() => 1, { every: 5 });
// @ts-expect-error A controller is not a probe scheduler.
createProbe(() => 1, { every: seconds(5), scheduler: controller });
