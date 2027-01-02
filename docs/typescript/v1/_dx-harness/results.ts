// The promises the guide makes about results, checked with the real package.
import {
  createRateController,
  LimitfulException,
  type LimitfulError,
  type LimitfulPromise,
  type LimitfulResult,
  type Result,
  type TaskFailed,
} from "limitful";

function check(condition: unknown): asserts condition {
  if (!condition) throw new Error("Unexpected result");
}

const controller = createRateController({ concurrency: 8 });
const input = { userId: "42" };
const lookup = async ({ userId }: typeof input) => ({ name: userId });
const loadUser = controller.wrap(lookup);

// ER-001, ER-002. One submission supports all readings.
let calls = 0;
const once = controller.wrap(() => ++calls)({});
const plain: Promise<LimitfulResult<number>> = once;
const first: number = await once.orThrow();
const settled: LimitfulResult<number> = await plain;
check(settled.ok && settled.value === first && settled.orThrow() === first);
check((await once.orThrow()) === 1 && calls === 1);
check(once instanceof Promise && !("orThrow" in Promise.prototype));
check(!("orThrow" in once.then(() => 1)));
check(!("orThrow" in once.orThrow()));
check(!("orThrow" in Promise.all([once])));
const nothing = controller.wrap(() => undefined);
check((await nothing({}).orThrow()) === undefined);

// Data with the shape of a result is still ordinary data under `wrap`.
const problem = { type: "not-found" } as const;
const payload = { ok: false, error: problem, requestId: "req" } as const;
const reply = Promise.resolve(payload);
check(
  (await controller
    .wrap(() => reply)({})
    .orThrow()) === payload,
);
check(!("orThrow" in reply) && !("orThrow" in payload));

// `wrapResult` reads the result and keeps the task's own error apart (D-258).
const find = controller.wrapResult(
  (query: typeof input): Result<number, typeof problem> =>
    query.userId ? { ok: true, value: 0 } : payload,
);
const found: LimitfulPromise<
  number,
  TaskFailed<typeof problem> | LimitfulError
> = find(input);
check((await found.orThrow()) === 0);
const missing = find({ userId: "" });
const failure = await missing;
check(!failure.ok && failure.error.type === "task-failed");
check(failure.error.cause === problem);
let thrown: unknown;
try {
  failure.orThrow();
} catch (error) {
  thrown = error;
}
check(thrown instanceof LimitfulException && thrown.error === failure.error);
const rejected: Promise<number> = missing.orThrow();
const caught = await rejected.catch((error: unknown) => error);
check(caught instanceof LimitfulException && caught.error === failure.error);
check((await missing) === failure);

// A wrapped function can be wrapped again. Each layer names its own failure.
const outer = createRateController({ concurrency: 1 }).wrapResult(find);
check((await outer(input).orThrow()) === 0);
const nested = await outer({ userId: "" });
check(!nested.ok && nested.error.type === "task-failed");
const inner = nested.error.cause;
check(inner.type === "task-failed" && inner.cause === problem);

// ER-004, ER-005. Throwing and rejecting keep even causes that are no Error.
const cause = { reason: "offline" };
const failures = await Promise.all([
  controller.wrap(() => {
    throw cause;
  })({}),
  controller.wrapResult((): Promise<Result<string, never>> =>
    Promise.reject(cause),
  )({}),
]);
for (const { ok, error } of failures as { ok: boolean; error?: unknown }[]) {
  check(!ok && (error as LimitfulError).type === "task-threw");
  check((error as { cause: unknown }).cause === cause);
}

export const notExecuted = () => {
  // @ts-expect-error An ordinary promise has no orThrow.
  plain.orThrow();
  // @ts-expect-error A call takes one object.
  loadUser(42);
  // @ts-expect-error A task that returns plain data is not a result task.
  controller.wrapResult(lookup);
};
