// INV-12: a task that misbehaves behind the neverthrow adapters is a
// failed job, and gives its slot back.
import { createRateController, milliseconds, seconds } from "limitful";
import { err, errAsync, ok, okAsync, type ResultAsync } from "neverthrow";
import { describe, expect, it } from "vitest";
import { asResultAsync, fromResult } from "../src/index.js";

const boom = (): never => {
  throw new Error("boom");
};

/** Looks like a promise, and throws as soon as it is awaited. */
const brokenThenable = (): unknown => ({
  // oxlint-disable-next-line unicorn/no-thenable -- a broken one is the point
  then: boom,
});

const TASKS: Readonly<Record<string, () => unknown>> = {
  "throws at once": boom,
  rejects: () => Promise.reject(new Error("rejected")),
  "returns a thenable that throws": brokenThenable,
  "returns nothing": () => undefined,
  "returns null": () => null,
  "returns a number": () => 7,
  "returns an object that is no result": () => ({}),
  "returns a result that cannot tell": () => ({ isOk: boom }),
  "returns a result whose value throws": () => ({
    isOk: () => true,
    get value() {
      return boom();
    },
  }),
  "resolves an ok result": () => Promise.resolve(ok(1)),
  "returns an err with a number": () => err(7),
  "returns an err with nothing": () => err(undefined),
  "returns an ok result": () => okAsync(1),
  "returns a failed ResultAsync": () => errAsync({ type: "domain" }),
};

type Task = (input: object) => ResultAsync<number, { type: string }>;

describe("a task given to fromResult", () => {
  it.each(Object.keys(TASKS))("that %s", async (name) => {
    const controller = createRateController({ concurrency: 1 });
    const run = asResultAsync(
      controller.wrapResult(fromResult(TASKS[name] as Task)),
    );
    const results = await Promise.all([run({}), run({}), run({})]);
    for (const result of results) {
      expect(
        result.isOk() || typeof result._unsafeUnwrapErr() === "object",
      ).toBe(true);
    }
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    expect((await controller.close()).ok).toBe(true);
  });
});

describe("a cancelled call behind asResultAsync", () => {
  it.each(["before submission", "while queued", "while running"])(
    "is an err, aborted %s",
    async (when) => {
      const controller = createRateController({
        concurrency: 1,
        executionTimeout: seconds(5),
        gracefulShutdownPeriod: milliseconds(1),
      });
      let end!: () => void;
      const run = asResultAsync(
        controller.wrap(() => new Promise<void>((resolve) => (end = resolve))),
      );
      const abort = new AbortController();
      if (when === "before submission") abort.abort();
      const first =
        when === "while queued" ? run({}) : run({}, { signal: abort.signal });
      const second =
        when === "while queued" ? run({}, { signal: abort.signal }) : undefined;
      abort.abort();
      const result = await (second ?? first);
      expect(result.isErr() && result.error).toMatchObject({
        type: "cancelled",
        reason: "caller",
      });
      end?.();
      await first;
      expect((await controller.close()).ok).toBe(true);
      expect(controller.snapshot().inFlight).toBe(0);
    },
  );
});
