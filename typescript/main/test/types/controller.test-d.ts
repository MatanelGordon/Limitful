// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  type AdaptiveCapacityPolicy,
  type CallOptions,
  type CapacityProposal,
  type Controller,
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
  createDeferredRetryQueue,
  createDynamicGroupController,
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  type GroupCapacityError,
  type GroupRoutingError,
  type LimitfulError,
  type LimitfulPromise,
  type LimitfulResult,
  milliseconds,
  minutes,
  type Result,
  type RetryError,
  startWithin,
  type TaskContext,
  type TaskFailed,
  type TaskThrewError,
  withRetry,
} from "../../src/index.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
const expectType = <_T extends true>(): void => {};

type User = Readonly<{ name: string }>;
type Missing = Readonly<{ type: "not-found"; id: string }>;
declare const findUser: (
  input: Readonly<{ userId: string }>,
) => Promise<Result<User, Missing>>;

const controller = createRateController({ concurrency: 1 });

// Input and output are inferred from the task.
const load = controller.wrap(
  async ({ userId }: { userId: string }, { signal }: TaskContext) =>
    ({ name: userId, aborted: signal.aborted }) as const,
);
const pending = load({ userId: "1" });
expectType<
  Equal<
    typeof pending,
    LimitfulPromise<{ readonly name: string; readonly aborted: boolean }>
  >
>();

// A result task keeps its own error apart.
const find = controller.wrapResult(findUser);
const found = await find({ userId: "1" });
expectType<
  Equal<typeof found, LimitfulResult<User, LimitfulError | TaskFailed<Missing>>>
>();
if (!found.ok && found.error.type === "task-failed") {
  expectType<Equal<typeof found.error.cause, Missing>>();
}

// orThrow returns the bare value.
const user = await find({ userId: "1" }).orThrow();
expectType<Equal<typeof user, User>>();

// map takes the same input and returns the same promises.
const many = load.map([{ userId: "1" }]);
expectType<Equal<(typeof many)[number], typeof pending>>();

// Call options.
void load(
  { userId: "1" },
  { id: "a", priority: 1, startDeadline: startWithin(milliseconds(1)) },
);

// @ts-expect-error A rate controller has no cost.
void load({ userId: "1" }, { cost: 2 });
// @ts-expect-error Nor does its map.
void load.map([{ userId: "1" }], { cost: 2 });
// @ts-expect-error An id belongs to one call.
void load.map([{ userId: "1" }], { id: "a" });
// @ts-expect-error Input must match the task.
void load({ user: "1" });
// @ts-expect-error Input is one object, not a primitive.
controller.wrap((id: string) => id);
// @ts-expect-error wrapResult needs a task that returns a Result.
controller.wrapResult(async (_: { userId: string }) => 5);
// @ts-expect-error A plain number is not a duration.
createRateController({ concurrency: 1, queueWaitTimeout: 500 });
// @ts-expect-error Waiting needs an explicit bound.
createRateController({ concurrency: 1, overflow: { type: "wait" } });
// @ts-expect-error The limit is required.
createRateController({});
const both = { deduplicateBy: () => "a", shareJobBy: () => "a" };
// @ts-expect-error A duplicate is either rejected or shared.
controller.wrap(async (_: { userId: string }) => 5, both);

// Any controller can be used through the shared interface.
const _general: Controller<
  unknown,
  Readonly<{ type: string }>,
  Omit<CallOptions, "cost">
> = controller;

// A throughput controller accepts a cost, and its strategy options cannot be mixed.
const throughput = createThroughputController({
  limit: 1,
  per: milliseconds(1),
  strategy: { type: "sliding-window" },
});
void throughput.wrap(async (_: { a: 1 }) => 1)({ a: 1 }, { cost: 2 });
createThroughputController({
  limit: 1,
  per: milliseconds(1),
  // @ts-expect-error Only a token bucket has a capacity.
  strategy: { type: "sliding-window", capacity: 5 },
});
// @ts-expect-error The strategy is required.
createThroughputController({ limit: 1, per: milliseconds(1) });
// A wrapped function composes through wrapResult without a second result layer.
const composed = throughput.wrapResult(load);
expectType<
  Equal<
    Awaited<ReturnType<typeof composed>>,
    LimitfulResult<
      { readonly name: string; readonly aborted: boolean },
      LimitfulError | TaskFailed<LimitfulError>
    >
  >
>();

// Group names are a union, and inputs must have the fields that routing reads.
const grouped = createGroupedRateController({
  groups: { premium: { concurrency: 2 }, free: { concurrency: 1 } },
  groupBy: (input: { readonly tier: "premium" | "free" }) => input.tier,
});
expectType<
  Equal<keyof ReturnType<typeof grouped.snapshot>["groups"], "premium" | "free">
>();
void grouped.wrap(async (_: { tier: "free"; path: string }) => 1);
// @ts-expect-error The input has no tier.
void grouped.wrap(async (_: { path: string }) => 1);
// @ts-expect-error A query has to name its group.
grouped.canStartNow();
// @ts-expect-error There is no such group.
grouped.canStartNow({ group: "gold" });
createGroupedRateController({
  groups: { premium: { concurrency: 2 } },
  // @ts-expect-error The name is misspelled.
  groupBy: (_: { a: 1 }) => "premuim",
});
// Only grouped controllers report routing errors.
const routed = grouped.wrap(async (_: { tier: "free" }) => 1);
expectType<
  Equal<
    Awaited<ReturnType<typeof routed>>,
    LimitfulResult<number, LimitfulError | GroupRoutingError>
  >
>();

// A dynamic group is a rate or a throughput group, decided by `per`.
type TenantId = string & { readonly brand: "tenant" };
const limits = { idleTimeToLive: minutes(1), maxActiveGroups: 10 };
const dynamic = createDynamicGroupController({
  ...limits,
  groupBy: (input: { readonly tenant: TenantId }) => input.tenant,
  configureGroup: (tenant) =>
    tenant.length > 3
      ? { limit: 1, per: null, maxQueued: 1 }
      : {
          limit: 1,
          per: milliseconds(1),
          strategy: { type: "fixed-window" },
          maxQueued: 1,
        },
});
const tenantCall = dynamic.wrap(async (_: { tenant: TenantId; n: 1 }) => 1);
expectType<
  Equal<
    Awaited<ReturnType<typeof tenantCall>>,
    LimitfulResult<
      number,
      LimitfulError | GroupRoutingError | GroupCapacityError
    >
  >
>();
// @ts-expect-error The input has no tenant.
void dynamic.wrap(async (_: { n: 1 }) => 1);
// @ts-expect-error A query has to name its group.
dynamic.canStartNow();
// @ts-expect-error A plain string is not a tenant.
dynamic.canStartNow({ group: "a" });
const byKey = { groupBy: (input: { readonly key: string }) => input.key };
// @ts-expect-error The bounds on groups are required.
createDynamicGroupController({
  ...byKey,
  configureGroup: () => ({ limit: 1, maxQueued: 1 }),
});
createDynamicGroupController({
  ...byKey,
  ...limits,
  // @ts-expect-error DGC-035: every group states its own queue bound.
  configureGroup: () => ({ limit: 1 }),
});
createDynamicGroupController({
  ...byKey,
  ...limits,
  // @ts-expect-error DGC-031: a throughput group needs a strategy.
  configureGroup: () => ({ limit: 1, per: minutes(1), maxQueued: 1 }),
});
createDynamicGroupController({
  ...byKey,
  ...limits,
  // @ts-expect-error DGC-033: a rate group has no throughput options.
  configureGroup: () => ({ limit: 1, maxQueued: 1, smooth: true }),
});

// DGC-032: either kind of group takes a scope or a policy.
const connected = createDynamicGroupController({
  ...byKey,
  ...limits,
  configureGroup: (key) =>
    key === "shared"
      ? {
          limit: 1,
          maxQueued: 1,
          synchronization: createInMemorySynchronization().scope(key),
        }
      : {
          limit: 9,
          per: minutes(1),
          strategy: { type: "fixed-window" },
          maxQueued: 1,
          adaptive: createDefaultOverclockPolicy({ nominal: 1 }),
        },
});
connected.subscribe((event) => {
  if (event.type === "capacity-changed") {
    expectType<Equal<typeof event.effectiveCapacity, number>>();
    expectType<Equal<typeof event.group, string | undefined>>();
  }
});

// Retrying adds its own errors and keeps the input and the call options.
const retried = withRetry(find, {
  classify: (error) =>
    error.type === "task-failed" && error.cause.type === "not-found"
      ? { type: "caller-error" }
      : { type: "transient-failure" },
});
expectType<
  Equal<
    Awaited<ReturnType<typeof retried>>,
    LimitfulResult<User, RetryError<TaskFailed<Missing> | LimitfulError>>
  >
>();
void retried({ userId: "1" }, { priority: 1 });
// @ts-expect-error A rate controller takes no cost, also when retried.
void retried({ userId: "1" }, { cost: 1 });
const plain = withRetry(async (input: { url: string }) => input.url.length);
expectType<
  Equal<
    Awaited<ReturnType<typeof plain>>,
    LimitfulResult<number, RetryError<TaskThrewError>>
  >
>();
// A function that returns a Limitful result is taken apart, also an async one.
const viaPromise = withRetry((input: { userId: string }) => find(input));
const viaAsync = withRetry(
  async (input: { userId: string }) => {
    const result = await find(input);
    return result;
  },
  {
    classify: (error) => {
      expectType<
        Equal<
          typeof error,
          TaskFailed<Missing> | LimitfulError | TaskThrewError
        >
      >();
      return { type: "ignore" };
    },
  },
);
type FindRetryError = RetryError<
  TaskFailed<Missing> | LimitfulError | TaskThrewError
>;
expectType<
  Equal<
    Awaited<ReturnType<typeof viaPromise>>,
    LimitfulResult<User, FindRetryError>
  >
>();
expectType<
  Equal<
    Awaited<ReturnType<typeof viaAsync>>,
    LimitfulResult<User, FindRetryError>
  >
>();
// @ts-expect-error It has no queue of its own.
void viaAsync({ userId: "1" }, { priority: 1 });
// @ts-expect-error Without a controller there is no queue.
void plain({ url: "" }, { priority: 1 });
// A retried function can be wrapped again, in either order.
const outer = createRateController({ concurrency: 1 }).wrapResult(plain);
expectType<
  Equal<
    Awaited<ReturnType<typeof outer>>,
    LimitfulResult<
      number,
      LimitfulError | TaskFailed<RetryError<TaskThrewError>>
    >
  >
>();

// A deferred queue types its jobs from the function it runs.
const deferred = createDeferredRetryQueue(
  async (input: { url: string }) => input.url.length,
  {
    onFinished: ({ input, result }) => {
      expectType<Equal<typeof input, Readonly<{ url: string }>>>();
      if (result.ok) expectType<Equal<typeof result.value, number>>();
    },
  },
);
// @ts-expect-error The input has the wrong type.
void deferred.submit({ url: 1 });
createDeferredRetryQueue(find, {
  onFinished: ({ result }) => {
    if (result.ok) expectType<Equal<typeof result.value, User>>();
  },
});

// A plain function is a policy, and a probe of a number is a safety source.
const plainPolicy: AdaptiveCapacityPolicy = (previous, sample) => ({
  state: previous,
  proposal:
    sample.outcome.type === "throttled"
      ? { type: "set", capacity: sample.effective - 2, reason: "custom" }
      : { type: "keep", reason: "steady" },
});
declare const pressureProbe: Readonly<{
  current(): Readonly<
    | { type: "empty" }
    | {
        type: "value";
        value: number;
        isFresh: boolean;
        sampledAt: number;
        generation: number;
      }
  >;
}>;
createRateController({ concurrency: 1, adaptive: plainPolicy });
createRateController({
  concurrency: 30,
  adaptive: createDefaultOverclockPolicy({
    nominal: 20,
    safety: () => pressureProbe.current(),
  }),
});
type Mode =
  Readonly<{ mode: "calm" }> | Readonly<{ mode: "hot"; since: number }>;
createAdaptivePolicy<Mode>({
  initialState: { mode: "calm" },
  decide: (previous, sample) => ({
    state:
      previous.mode === "calm" ? { mode: "hot", since: sample.now } : previous,
    proposal: { type: "keep", reason: "steady" },
  }),
});
// The ceiling is the controller's own number, so it is not written twice.
// @ts-expect-error
createDefaultOverclockPolicy({ nominal: 20, maximum: 30 });
// @ts-expect-error a reason comes from a fixed set
export const freeReason: CapacityProposal = { type: "keep", reason: "user 42" };
// It takes a Limitful result apart as well.
const deferredFind = createDeferredRetryQueue(
  async (input: { userId: string }) => {
    const result = await find(input);
    return result;
  },
  {
    onFinished: ({ result }) => {
      if (result.ok) expectType<Equal<typeof result.value, User>>();
      else expectType<Equal<typeof result.error, FindRetryError>>();
    },
  },
);
const deferredJob = await deferredFind.submit({ userId: "1" }).orThrow();
expectType<
  Equal<Awaited<typeof deferredJob.done>, LimitfulResult<User, FindRetryError>>
>();
