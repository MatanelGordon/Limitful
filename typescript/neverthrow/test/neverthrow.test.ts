import {
  createRateController,
  type LimitfulError,
  LimitfulException,
  type TaskContext,
  withRetry,
} from "limitful";
import {
  err,
  errAsync,
  ok,
  okAsync,
  type Result as NeverthrowResult,
  ResultAsync,
} from "neverthrow";
import { describe, expect, it } from "vitest";
import { asResult, asResultAsync, fromResult } from "../src/index.js";

type User = Readonly<{ name: string }>;
type Missing = Readonly<{ type: "not-found"; id: string }>;
type Lookup = Readonly<{ userId: string }>;

const ada: User = { name: "Ada" };
const missing: Missing = { type: "not-found", id: "42" };
const lookup: Lookup = { userId: "42" };

const create = () => createRateController({ concurrency: 1 });

describe("asResult", () => {
  it("converts a settled success and keeps the value's identity", async () => {
    const settled = await create().wrap((_: Lookup) => ada)(lookup);
    const result = asResult(settled);
    expect(result.isOk()).toBe(true);
    expect(result.unwrapOr(undefined)).toBe(ada);
  });

  it("converts a settled failure and keeps the error's identity", async () => {
    const cause = new Error("boom");
    const settled = await create().wrap((_: Lookup) => Promise.reject(cause))(
      lookup,
    );
    const error = asResult(settled).match(
      () => undefined,
      (it) => it,
    );
    expect(error).toMatchObject({ type: "task-threw", cause });
    expect(error).toBe(settled.ok ? undefined : settled.error);
  });

  it("converts plain data, including an undefined value", () => {
    expect(asResult({ ok: true, value: undefined })).toEqual(ok(undefined));
    expect(asResult({ ok: false, error: missing })).toEqual(err(missing));
  });
});

describe("asResultAsync with a pending call", () => {
  it("reads one request, however often the result is used", async () => {
    let requests = 0;
    const load = create().wrap((_: Lookup) => {
      requests++;
      return Promise.resolve(ada);
    });
    const pending = load(lookup);
    const first = asResultAsync(pending);
    const second = asResultAsync(pending);

    expect(first).toBeInstanceOf(ResultAsync);
    expect(await first.map(({ name }) => name)).toEqual(ok("Ada"));
    expect(await first).toEqual(ok(ada));
    expect(await second).toEqual(ok(ada));
    expect(await pending.orThrow()).toBe(ada);
    expect(requests).toBe(1);
  });

  it("leaves the original promise as it was", async () => {
    const pending = create().wrap((_: Lookup) => Promise.reject(missing))(
      lookup,
    );
    expect((await asResultAsync(pending)).isErr()).toBe(true);
    expect((await pending).ok).toBe(false);
    await expect(pending.orThrow()).rejects.toBeInstanceOf(LimitfulException);
  });

  it("converts the promise of close()", async () => {
    expect(await asResultAsync(create().close())).toEqual(ok(undefined));
  });

  it("converts each promise of map()", async () => {
    const load = create().wrap(({ userId }: Lookup) => userId);
    const pending = load.map([{ userId: "1" }, { userId: "2" }]);
    const all = ResultAsync.combine(pending.map((it) => asResultAsync(it)));
    expect(await all).toEqual(ok(["1", "2"]));
  });
});

describe("asResultAsync with a controlled function", () => {
  it("submits once per call and not before it", async () => {
    const seen: string[] = [];
    const load = asResultAsync(
      create().wrap(({ userId }: Lookup) => {
        seen.push(userId);
        return ada;
      }),
    );
    expect(seen).toEqual([]);
    const result = load(lookup);
    expect(await result.map(({ name }) => name)).toEqual(ok("Ada"));
    expect(await result).toEqual(ok(ada));
    expect(seen).toEqual(["42"]);
  });

  it("passes the call options on", async () => {
    const abort = new AbortController();
    abort.abort();
    const load = asResultAsync(create().wrap((_: Lookup) => ada));
    const result = await load(lookup, { id: "mine", signal: abort.signal });
    expect(result.isErr() && result.error).toMatchObject({
      type: "cancelled",
      jobId: "mine",
    });
  });

  it("reports a call that was never run as an error value", async () => {
    const controller = create();
    const load = asResultAsync(controller.wrap((_: Lookup) => ada));
    await controller.close();
    const types = await load(lookup).match(
      () => "ok",
      (error: LimitfulError) => error.type,
    );
    expect(types).toBe("controller-closed");
  });

  it("adapts a retried function", async () => {
    const load = asResultAsync(withRetry((_: Lookup) => ada));
    expect(await load(lookup)).toEqual(ok(ada));
  });

  // Vitest fails the run on any unhandled rejection.
  it("causes no unhandled rejection when nobody reads a failure", async () => {
    const controller = create();
    const load = asResultAsync(
      controller.wrap((_: Lookup) => Promise.reject(new Error("boom"))),
    );
    void load(lookup);
    void load(lookup).map(() => 1);
    await controller.close();
    expect(controller.snapshot().totals.failed).toBe(2);
  });
});

describe("fromResult with a result", () => {
  it("converts both outcomes to plain data", () => {
    expect(fromResult(ok(ada))).toStrictEqual({ ok: true, value: ada });
    const failed = fromResult(err(missing));
    expect(failed).toStrictEqual({ ok: false, error: missing });
    expect(failed.ok ? undefined : failed.error).toBe(missing);
  });

  it("converts a ResultAsync to a promise of plain data", async () => {
    const converted = fromResult(okAsync(ada));
    expect(converted).toBeInstanceOf(Promise);
    expect(await converted).toStrictEqual({ ok: true, value: ada });
    expect(await fromResult(errAsync(missing))).toStrictEqual({
      ok: false,
      error: missing,
    });
  });

  it.each(["not found", "", 0, false, null, undefined, 1n])(
    "boxes the primitive error %s",
    (value) => {
      expect(fromResult(err(value))).toStrictEqual({
        ok: false,
        error: { type: "primitive-error", value },
      });
    },
  );

  it("boxes a branded primitive, as its type says", () => {
    type UserId = string & { readonly __brand: "UserId" };
    const value = "42" as UserId;
    const converted = fromResult(err<User, UserId>(value));
    expect(converted.ok ? undefined : converted.error.value).toBe(value);
  });

  it("keeps any kind of object error as it is", () => {
    for (const error of [new Error("boom"), [1], () => 1]) {
      const converted = fromResult(err(error));
      expect(converted.ok ? undefined : converted.error).toBe(error);
    }
  });

  it("gives back an equal result after a round trip", () => {
    expect(asResult(fromResult(ok(ada)))).toEqual(ok(ada));
    expect(asResult(fromResult(err(missing)))).toEqual(err(missing));
  });
});

const run = (task: (input: Lookup) => NeverthrowResult<User, Missing>) =>
  create().wrapResult(fromResult(task))(lookup);

describe("fromResult with a task", () => {
  it("adapts a task that returns a Result", async () => {
    expect(await run(() => ok(ada))).toMatchObject({ ok: true, value: ada });
    expect(await run(() => err(missing))).toMatchObject({
      ok: false,
      error: { type: "task-failed", cause: missing },
    });
  });

  it("adapts a task that returns a ResultAsync", async () => {
    const find = create().wrapResult(
      fromResult(({ userId }: Lookup) =>
        userId === "42" ? okAsync(ada) : errAsync(missing),
      ),
    );
    expect(await find(lookup).orThrow()).toBe(ada);
    expect(await find({ userId: "1" })).toMatchObject({
      error: { type: "task-failed", cause: missing },
    });
  });

  it("adapts an async task", async () => {
    const find = create().wrapResult(
      // oxlint-disable-next-line typescript/require-await
      fromResult(async (_: Lookup) => err("not found")),
    );
    expect(await find(lookup)).toMatchObject({
      error: {
        type: "task-failed",
        cause: { type: "primitive-error", value: "not found" },
      },
    });
  });

  it("does not run the task before it is called, and passes the context", async () => {
    const contexts: TaskContext[] = [];
    const task = fromResult((_: Lookup, context: TaskContext) => {
      contexts.push(context);
      return ok(context.jobId);
    });
    const find = create().wrapResult(task);
    expect(contexts).toEqual([]);
    expect(await find(lookup, { id: "mine" }).orThrow()).toBe("mine");
    expect(contexts).toHaveLength(1);
    expect(contexts[0]?.signal).toBeInstanceOf(AbortSignal);
  });

  it("leaves a thrown or rejected task to the controller", async () => {
    const cause = new Error("boom");
    const controller = create();
    const throws = controller.wrapResult(
      fromResult((_: Lookup): NeverthrowResult<User, Missing> => {
        throw cause;
      }),
    );
    const rejects = controller.wrapResult(
      fromResult(
        (_: Lookup) => new ResultAsync<User, Missing>(Promise.reject(cause)),
      ),
    );
    for (const find of [throws, rejects]) {
      expect(await find(lookup)).toMatchObject({
        error: { type: "task-threw", cause },
      });
    }
  });

  it.each([undefined, null, 5, { ok: true, value: ada }])(
    "reports an untyped task that returns %s instead of a result",
    async (returned) => {
      const task = (() => returned) as unknown as () => NeverthrowResult<
        User,
        Missing
      >;
      expect(await run(task)).toMatchObject({
        ok: false,
        error: { type: "task-threw", cause: expect.any(TypeError) },
      });
    },
  );

  it("works in both directions around one controller", async () => {
    let requests = 0;
    const find = asResultAsync(
      create().wrapResult(
        fromResult((_: Lookup) => {
          requests++;
          return errAsync(missing);
        }),
      ),
    );
    const found = find(lookup).mapErr((error) =>
      error.type === "task-failed" ? error.cause.id : error.type,
    );
    expect(await found).toEqual(err("42"));
    expect(await found).toEqual(err("42"));
    expect(requests).toBe(1);
  });
});
