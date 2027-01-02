// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  type CloseError,
  createRateController,
  createThroughputController,
  type LimitfulError,
  type LimitfulResult,
  milliseconds,
  type Result,
  type TaskContext,
  type TaskFailed,
} from "limitful";
import {
  err,
  errAsync,
  ok,
  okAsync,
  type Result as NeverthrowResult,
  type ResultAsync,
} from "neverthrow";
import {
  asResult,
  asResultAsync,
  fromResult,
  type PrimitiveError,
} from "../../src/index.js";

type Equal<A, B> =
  (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2
    ? true
    : false;
const expectType = <_T extends true>(): void => {};

type User = Readonly<{ name: string }>;
type Missing = Readonly<{ type: "not-found"; id: string }>;
type Lookup = Readonly<{ userId: string }>;
declare const user: User;
declare const missing: Missing;

const controller = createRateController({ concurrency: 1 });
const load = controller.wrap(async (_: Lookup) => user);

// A settled result and a pending call keep their value and error types.
const settled = asResult(await load({ userId: "1" }));
expectType<Equal<typeof settled, NeverthrowResult<User, LimitfulError>>>();
const pending = asResultAsync(load({ userId: "1" }));
expectType<Equal<typeof pending, ResultAsync<User, LimitfulError>>>();
const closed = asResultAsync(controller.close());
expectType<Equal<typeof closed, ResultAsync<void, CloseError>>>();

// An adapted function keeps its input and its options.
const safeLoad = asResultAsync(load);
const loaded = safeLoad({ userId: "1" }, { priority: 1 });
expectType<Equal<typeof loaded, ResultAsync<User, LimitfulError>>>();
// @ts-expect-error Input must match the task.
void safeLoad({ user: "1" });
// @ts-expect-error A rate controller has no cost.
void safeLoad({ userId: "1" }, { cost: 2 });
const throughput = createThroughputController({
  limit: 1,
  per: milliseconds(1),
  strategy: { type: "sliding-window" },
});
void asResultAsync(throughput.wrap(async (_: Lookup) => 1))(
  { userId: "1" },
  { cost: 2 },
);
const ordinary = Promise.resolve<Result<User, Missing>>({
  ok: true,
  value: user,
});
// @ts-expect-error Any other promise may reject, so neverthrow has to convert it.
asResultAsync(ordinary);

// Results become plain data. Object errors stay, primitive ones are boxed.
declare const found: NeverthrowResult<User, Missing>;
const plain = fromResult(found);
expectType<Equal<typeof plain, Result<User, Missing>>>();
declare const foundLater: ResultAsync<User, Missing | "gone">;
const plainLater = fromResult(foundLater);
expectType<
  Equal<
    typeof plainLater,
    Promise<Result<User, Missing | PrimitiveError<"gone">>>
  >
>();
declare const untyped: NeverthrowResult<User, unknown>;
const unknownError = fromResult(untyped);
expectType<Equal<typeof unknownError, Result<User, object>>>();

// A branded primitive is an object to TypeScript only, so it is boxed as well.
type UserId = string & { readonly __brand: "UserId" };
type Code = number & { readonly __brand: "Code" };
declare const branded: NeverthrowResult<User, UserId | Code | Missing>;
const brandedError = fromResult(branded);
expectType<
  Equal<
    typeof brandedError,
    Result<User, PrimitiveError<UserId> | PrimitiveError<Code> | Missing>
  >
>();
declare const empty: NeverthrowResult<User, null | undefined | symbol | 1n>;
const emptyError = fromResult(empty);
expectType<
  Equal<
    typeof emptyError,
    Result<
      User,
      | PrimitiveError<null>
      | PrimitiveError<undefined>
      | PrimitiveError<symbol>
      | PrimitiveError<1n>
    >
  >
>();

// Another installed version of neverthrow has types of its own.
interface OtherOk<T> {
  readonly value: T;
  isOk(): boolean;
  isErr(): boolean;
}
interface OtherErr<E> {
  readonly error: E;
  isOk(): boolean;
  isErr(): boolean;
}
type OtherResult<T, E> = OtherOk<T> | OtherErr<E>;
interface OtherResultAsync<T, E> {
  then<A, B>(
    successCallback?: (result: OtherResult<T, E>) => A | PromiseLike<A>,
    failureCallback?: (reason: unknown) => B | PromiseLike<B>,
  ): PromiseLike<A | B>;
}
declare const other: OtherResult<User, Missing | "gone">;
declare const otherLater: OtherResultAsync<User, Missing | "gone">;
const fromOther = fromResult(other);
expectType<
  Equal<typeof fromOther, Result<User, Missing | PrimitiveError<"gone">>>
>();
const fromOtherLater = fromResult(otherLater);
expectType<Equal<typeof fromOtherLater, Promise<typeof fromOther>>>();
const fromOtherTask = controller.wrapResult(
  fromResult((_: Lookup) => otherLater),
);
expectType<
  Equal<
    Awaited<ReturnType<typeof fromOtherTask>>,
    LimitfulResult<
      User,
      LimitfulError | TaskFailed<Missing | PrimitiveError<"gone">>
    >
  >
>();

// Tasks infer input, value and error, also from several return statements.
const find = controller.wrapResult(
  fromResult(async ({ userId }: Lookup, { signal }: TaskContext) => {
    if (signal.aborted) return err("stopped" as const);
    return userId === "1" ? ok(user) : err(missing);
  }),
);
const result = await find({ userId: "1" });
expectType<
  Equal<
    typeof result,
    LimitfulResult<
      User,
      LimitfulError | TaskFailed<Missing | PrimitiveError<"stopped">>
    >
  >
>();
const findAsync = controller.wrapResult(
  fromResult(({ userId }: Lookup) =>
    userId === "1" ? okAsync(user) : errAsync(missing),
  ),
);
const resultAsync = await findAsync({ userId: "1" });
expectType<
  Equal<
    typeof resultAsync,
    LimitfulResult<User, LimitfulError | TaskFailed<Missing>>
  >
>();
const findSync = controller.wrapResult(
  fromResult(({ userId }: Lookup) =>
    userId === "1" ? ok(user) : err(missing),
  ),
);
expectType<Equal<typeof findSync, typeof findAsync>>();
// @ts-expect-error Input must match the task.
void findAsync({ user: "1" });
// A task may have no failure of its own.
const always = controller.wrapResult(fromResult((_: Lookup) => ok(user)));
expectType<
  Equal<
    Awaited<ReturnType<typeof always>>,
    LimitfulResult<User, LimitfulError | TaskFailed<never>>
  >
>();
// @ts-expect-error A promise of a number is no result.
fromResult(async (_: Lookup) => 5);
// @ts-expect-error Nor is a number.
fromResult((_: Lookup) => 5);
// @ts-expect-error Nor is nothing.
fromResult((_: Lookup) => {});
// @ts-expect-error One branch without a result is enough to refuse the task.
fromResult((_: Lookup) => (user.name === "" ? ok(user) : undefined));
// @ts-expect-error A plain Limitful result needs no adapter.
fromResult((_: Lookup) => ({ ok: true, value: user }) as const);
// @ts-expect-error A task takes one object.
fromResult((_: string) => ok(user));
// @ts-expect-error A neverthrow task needs the adapter.
controller.wrapResult((_: Lookup) => okAsync(user));

// There and back again.
const both = asResultAsync(findAsync)({ userId: "1" });
expectType<
  Equal<typeof both, ResultAsync<User, LimitfulError | TaskFailed<Missing>>>
>();
