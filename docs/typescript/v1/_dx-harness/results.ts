// check.sh supplies the public types from controller.md. The test double
// executes a single task directly, without simulating a queue or timing.
type StartDeadline = object;
type CloseError = object;
type Clock = object;
type SynchronizationScope = object;

function execute<T, E extends object>(
  task: () => Awaitable<Result<T, E>>,
): LimitfulPromise<T, E | LimitfulError> {
  const pending = (async (): Promise<LimitfulResult<T, E | LimitfulError>> => {
    let result: Result<T, E | LimitfulError>;
    try {
      result = await task();
    } catch (cause) {
      result = { ok: false, error: { type: "task-threw", jobId: "1", cause } };
    }
    if (result.ok) {
      const { value } = result;
      return Object.freeze({ ok: true as const, value, orThrow: () => value });
    }
    const { error } = result;
    return Object.freeze({
      ok: false as const,
      error,
      orThrow(): never {
        throw new LimitfulException(error);
      },
    });
  })();
  return Object.assign(pending, {
    orThrow: () => pending.then((result) => result.orThrow()),
  });
}

const context: TaskContext = {
  jobId: "1",
  signal: new AbortController().signal,
};
const controller: Pick<Controller<unknown, never>, "wrap" | "wrapResult"> = {
  wrap<I extends object, T>(task: Task<I, T>) {
    return (input: Readonly<I>) =>
      execute<T, never>(async () => ({
        ok: true,
        value: await task(input, context),
      }));
  },
  wrapResult<I extends object, T, E extends object>(task: ResultTask<I, T, E>) {
    return (input: Readonly<I>) => execute(() => task(input, context));
  },
};

function check(condition: unknown): asserts condition {
  if (!condition) throw new Error("Unexpected result");
}

const input = { userId: "42" };
const lookup = async ({ userId }: typeof input) => ({ name: userId });
const loadUser = controller.wrap(lookup);

// ER-001, ER-002. The same submission supports all three readings.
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
check(
  (await controller
    .wrap(() => undefined)({})
    .orThrow()) === undefined,
);

// A response with the shape of a result is still ordinary data under wrap.
const problem = { type: "not-found" } as const;
const payload = { ok: false, error: problem, requestId: "req" } as const;
const vendor = Promise.resolve(payload);
check(
  (await controller
    .wrap(() => vendor)({})
    .orThrow()) === payload,
);
check(!("orThrow" in vendor));

const find = controller.wrapResult(
  (query: typeof input): Result<number, typeof problem> =>
    query.userId ? { ok: true, value: 0 } : payload,
);
const found: LimitfulPromise<number, typeof problem | LimitfulError> =
  find(input);
check((await found.orThrow()) === 0);
const missing = find({ userId: "" });
const failure = await missing;
check(!failure.ok && failure.error === problem);
let thrown: unknown;
try {
  failure.orThrow();
} catch (error) {
  thrown = error;
}
check(thrown instanceof LimitfulException && thrown.error === problem);
const rejected: Promise<number> = missing.orThrow();
const caught = await rejected.catch((error: unknown) => error);
check(caught instanceof LimitfulException && caught.error === problem);
check((await missing) === failure);
check(!("orThrow" in payload));
const nested = controller.wrapResult(find);
const forwarded: number = await nested(input).orThrow();
check(forwarded === 0);
const forwardedFailure = await nested({ userId: "" });
check(!forwardedFailure.ok && forwardedFailure.error === problem);

// ER-004, ER-005. Throwing and rejecting preserve even non-Error causes.
const cause = { reason: "offline" };
const [sync, asyncFailure] = await Promise.all([
  controller.wrap(() => {
    throw cause;
  })({}),
  controller.wrapResult((): Promise<Result<string, never>> =>
    Promise.reject(cause),
  )({}),
]);
for (const item of [sync, asyncFailure]) {
  check(
    !item.ok && item.error.type === "task-threw" && item.error.cause === cause,
  );
}
if (false) {
  // @ts-expect-error An ordinary Promise has no orThrow, even with this payload.
  plain.orThrow();
  // @ts-expect-error Business work only submits one object.
  loadUser(42);
  // @ts-expect-error A regular value task is not an explicit Result task.
  controller.wrapResult(lookup);
}
