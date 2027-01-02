import { describe, expect, it } from "vitest";
import {
  createRateController,
  exponentialBackoff,
  exponentialBackoffPolicy,
  type LimitfulPromise,
  milliseconds,
  type OutcomeClass,
  type Result,
  type RetryEvent,
  type RetryOptions,
  seconds,
  startWithin,
  type TaskContext,
  type TaskThrewError,
  withRetry,
} from "../src/index.js";
import { item, type Item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** A task that throws until its `succeedOn`th call. */
function flaky(succeedOn: number, clock = new VirtualClock(0)) {
  const calls: number[] = [];
  const task = (_: Item): string => {
    calls.push(clock.now());
    if (calls.length < succeedOn) throw new Error(`boom ${calls.length}`);
    return "done";
  };
  return { calls, clock, task };
}

const errorOf = async (
  call: PromiseLike<Result<unknown, object>>,
): Promise<object> => {
  const result = await call;
  if (result.ok) throw new Error("The call succeeded.");
  return result.error;
};

/** Runs with these classifications, one per attempt. Returns the calls and the error. */
const attemptsWith = async (answers: OutcomeClass["type"][]) => {
  const { calls, clock, task } = flaky(99);
  const call = withRetry(task, {
    attempts: 5,
    clock,
    classify: (_, { attempt }) => ({
      type: answers[attempt - 1] ?? "ignore",
    }),
  })(item(1));
  await clock.advance(1_000);
  return [calls.length, await errorOf(call)];
};

const always = (): OutcomeClass => ({ type: "transient-failure" });
const quarter = (): number => 0.25;
const broken = (): never => {
  throw new Error("bug");
};

/** A clock whose `now()` throws while `isBroken` is set. */
class BreakableClock extends VirtualClock {
  isBroken = false;
  override now(): number {
    return this.isBroken ? broken() : super.now();
  }
}

describe("attempts and delays", () => {
  // RD-001, RD-004, RD-021 and D-249: three attempts, 100 ms apart
  // RD-010: the final error holds every attempt's error
  it("makes three attempts by default and reports every error", async () => {
    const { calls, clock, task } = flaky(99);
    const call = withRetry(task, { clock })(item(1));
    await clock.advance(1_000);
    expect(calls).toEqual([0, 100, 200]);
    expect(await call).toMatchObject({
      error: {
        type: "retry-exhausted",
        reason: "no-attempts-left",
        attempts: 3,
        errors: [1, 2, 3].map((n) => ({
          type: "task-threw",
          cause: new Error(`boom ${n}`),
        })),
      },
    });
  });

  // RD-002
  it("calls once and never waits with one attempt", async () => {
    const { calls, clock, task } = flaky(99);
    expect(
      await errorOf(withRetry(task, { attempts: 1, clock })(item(1))),
    ).toMatchObject({ type: "retry-exhausted", attempts: 1 });
    expect(calls).toHaveLength(1);
    expect(clock.pendingTimers).toBe(0);
  });

  // RD-003
  it("does nothing extra when the first attempt succeeds", async () => {
    const { clock, task } = flaky(1);
    const events: unknown[] = [];
    const run = withRetry(task, { clock, onEvent: (it) => events.push(it) });
    expect(await run(item(1)).orThrow()).toBe("done");
    expect(events).toEqual([]);
    expect(clock.pendingTimers).toBe(0);
  });

  // RD-005
  it("accepts a fixed delay, also zero", async () => {
    const { calls, clock, task } = flaky(99);
    void withRetry(task, { delay: seconds(1), clock })(item(1));
    await clock.advance(5_000);
    expect(calls).toEqual([0, 1_000, 2_000]);
    const fast = flaky(3);
    const call = withRetry(fast.task, {
      delay: milliseconds(0),
      clock: fast.clock,
    })(item(1));
    await fast.clock.advance(0);
    expect((await call).ok).toBe(true);
  });

  // RD-011
  it("tells the backoff policy everything about the failure", async () => {
    const { calls, clock, task } = flaky(3);
    const seen: unknown[] = [];
    const call = withRetry(task, {
      clock,
      random: () => 0.5,
      backoff: ({ attempt, elapsedMs, error, errors, input, random }) => {
        seen.push([attempt, elapsedMs, error.cause, errors.length, input]);
        return milliseconds(attempt * 100 * random());
      },
    })(item(7));
    await clock.advance(1_000);
    expect((await call).ok).toBe(true);
    expect(calls).toEqual([0, 50, 150]);
    expect(seen).toEqual([
      [1, 0, new Error("boom 1"), 1, item(7)],
      [2, 50, new Error("boom 2"), 2, item(7)],
    ]);
  });

  // RD-012
  it("announces each failed attempt once", async () => {
    const { clock, task } = flaky(99);
    const events: RetryEvent<TaskThrewError>[] = [];
    void withRetry(task, {
      attempts: 2,
      clock,
      onEvent: (it) => events.push(it),
    })(item(1), { id: "mine" });
    await clock.advance(1_000);
    expect(events).toMatchObject([
      { type: "attempt-failed", callId: "mine", attempt: 1, nextDelay: 100 },
      { callId: "mine", attempt: 2, nextDelay: undefined, elapsedMs: 100 },
    ]);
  });

  it("is not affected by a listener that throws", async () => {
    const { clock, task } = flaky(2);
    const errors: unknown[] = [];
    const call = withRetry(task, {
      clock,
      onEvent: () => {
        throw new Error("telemetry");
      },
      onListenerError: (error) => errors.push(error),
    })(item(1));
    await clock.advance(100);
    expect((await call).ok).toBe(true);
    expect(errors).toEqual([new Error("telemetry")]);
  });
});

describe("what is retried", () => {
  // RD-009: stops at once. A single error passes through, more are kept together.
  it("stops when the classifier says so", async () => {
    expect(await attemptsWith(["caller-error"])).toMatchObject([
      1,
      { type: "task-threw" },
    ]);
    expect(
      await attemptsWith(["throttled", "overloaded", "transient-failure"]),
    ).toMatchObject([
      4,
      { type: "retry-exhausted", reason: "not-retryable", attempts: 4 },
    ]);
  });

  // D-250: no exception type is excluded
  it("retries a TypeError, which is how fetch reports network failures", async () => {
    const clock = new VirtualClock();
    let calls = 0;
    void withRetry(
      () => {
        calls++;
        throw new TypeError("fetch failed");
      },
      { clock },
    )(item(1));
    await clock.advance(1_000);
    expect(calls).toBe(3);
  });

  // RD-022, D-250: a full queue means overload, so it is not retried unless asked
  it("does not retry a refusal by default, but a classifier may", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({
      concurrency: 1,
      maxQueued: 1,
      clock,
    });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    void run(item(1));
    void run(item(2));
    const events: unknown[] = [];
    const onEvent = (event: unknown): unknown => events.push(event);
    expect(
      await errorOf(withRetry(run, { clock, onEvent })(item(3))),
    ).toMatchObject({ type: "queue-full" });
    expect(events).toHaveLength(1);

    const stubborn = withRetry(run, {
      clock,
      classify: () => ({ type: "overloaded" }),
    })(item(4));
    await settle();
    task.succeed(1);
    await clock.advance(100);
    task.succeed(2);
    await settle();
    task.succeed(4);
    expect((await stubborn).ok).toBe(true);
  });

  it("does not retry execution timeouts by default", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({
      concurrency: 1,
      executionTimeout: milliseconds(10),
      clock,
    });
    const task = new ManualTask();
    const call = withRetry(controller.wrap(task.run), { clock })(item(1));
    await clock.advance(1_000);
    expect(await errorOf(call)).toMatchObject({
      type: "timed-out",
      stage: "execution",
    });
    expect(task.started).toEqual([1]);
  });

  // D-250: an inner retry that gave up is not repeated by an outer one
  it("does not multiply nested retries", async () => {
    const { calls, clock, task } = flaky(99);
    const controller = createRateController({ concurrency: 1, clock });
    const inner = withRetry(task, { attempts: 2, clock });
    for (const outer of [
      withRetry(inner, { clock }),
      withRetry(controller.wrapResult(inner), { clock }),
      withRetry((it: Item) => inner(it).orThrow(), { clock }),
    ]) {
      calls.length = 0;
      const call = outer(item(1));
      await clock.advance(1_000);
      expect((await call).ok).toBe(false);
      expect(calls).toHaveLength(2);
    }
  });

  it("retries the typed failures of a controlled function", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({ concurrency: 1, clock });
    let calls = 0;
    const load = controller.wrapResult(
      async (_: Item): Promise<Result<number, { type: "busy" }>> =>
        ++calls < 3
          ? { ok: false, error: { type: "busy" } }
          : { ok: true, value: calls },
    );
    const call = withRetry(load, { clock })(item(1));
    await clock.advance(1_000);
    expect(await call.orThrow()).toBe(3);
  });

  it("understands a function that returns a Limitful promise", async () => {
    const { calls, clock, task } = flaky(2);
    const controller = createRateController({ concurrency: 1, clock });
    const controlled = controller.wrap(task);
    const call = withRetry(
      (input: Item, { signal }: TaskContext): LimitfulPromise<string> =>
        controlled(input, { signal }),
      { clock },
    )(item(1));
    await clock.advance(1_000);
    expect(await call.orThrow()).toBe("done");
    expect(calls).toHaveLength(2);
  });

  // D-250, D-258: as with `wrap`, a plain object is a value
  it("does not take plain data for a failure", async () => {
    const { clock } = flaky(1);
    const answer = { ok: false, error: { type: "busy" } };
    const call = withRetry((_: Item) => answer, { clock })(item(1));
    expect(await call.orThrow()).toBe(answer);
  });

  it.each<[string, RetryOptions<Item, TaskThrewError>]>([
    [
      "a classifier that throws",
      {
        classify: () => {
          throw new Error("bug");
        },
      },
    ],
    ["an unknown class", { classify: () => ({ type: "maybe" }) as never }],
    ["a backoff without a duration", { backoff: () => Number.NaN as never }],
  ])("reports %s instead of retrying", async (_, options) => {
    const { calls, clock, task } = flaky(99);
    const events: unknown[] = [];
    const onEvent = (event: unknown): unknown => events.push(event);
    expect(
      await errorOf(withRetry(task, { ...options, clock, onEvent })(item(1))),
    ).toMatchObject({
      type: "retry-policy-threw",
      errors: [{ type: "task-threw" }],
    });
    expect(calls).toHaveLength(1);
    // RD-012: the attempt failed all the same.
    expect(events).toMatchObject([{ attempt: 1, nextDelay: undefined }]);
  });

  it("never rejects if random throws", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const call = withRetry(controller.wrap(flaky(99).task), {
      clock,
      random: broken,
      retryPriority: { type: "probabilistic", probability: 0.5 },
    })(item(1));
    await clock.advance(1_000);
    expect(await errorOf(call)).toMatchObject({
      type: "retry-policy-threw",
      cause: new Error("bug"),
      errors: [{ type: "task-threw" }],
    });
  });

  it("never rejects if the clock throws, whenever that is", async () => {
    const clock = new BreakableClock(0);
    const task = new ManualTask();
    const run = withRetry(task.run, { clock });
    const expected = { type: "retry-policy-threw", cause: new Error("bug") };
    clock.isBroken = true;
    expect(await errorOf(run(item(1)))).toMatchObject({
      ...expected,
      errors: [],
    });
    clock.isBroken = false;
    const call = run(item(2));
    await settle();
    clock.isBroken = true;
    task.fail(2, new Error("boom"));
    expect(await errorOf(call)).toMatchObject({
      ...expected,
      errors: [{ type: "task-threw" }],
    });
  });

  // The signal may abort inside the policy. Then the announced retry would be a lie.
  it("announces no retry that the classifier has cancelled", async () => {
    const { clock, task } = flaky(99);
    const abort = new AbortController();
    const events: unknown[] = [];
    const call = withRetry(task, {
      clock,
      classify: () => {
        abort.abort();
        return { type: "transient-failure" };
      },
      onEvent: (event) => events.push(event),
    })(item(1), { signal: abort.signal });
    expect(await errorOf(call)).toMatchObject({ type: "cancelled" });
    expect(events).toMatchObject([{ attempt: 1, nextDelay: undefined }]);
  });
});

describe("cancellation", () => {
  // RD-006, RD-008
  it("ends during an attempt, whatever the classifier says", async () => {
    const clock = new VirtualClock();
    const task = new ManualTask();
    const abort = new AbortController();
    const call = withRetry(task.run, { classify: always, clock })(item(1), {
      signal: abort.signal,
    });
    await settle();
    abort.abort();
    expect(await errorOf(call)).toMatchObject({
      type: "cancelled",
      stage: "executing",
      reason: "caller",
    });
    expect(task.contexts.get(1)?.signal.aborted).toBe(true);
    task.fail(1, new Error("late"));
    await clock.advance(1_000);
    expect(task.started).toEqual([1]);
  });

  // RD-007
  it("ends during the wait, and removes its timer", async () => {
    const { calls, clock, task } = flaky(99);
    const abort = new AbortController();
    const call = withRetry(task, { clock })(item(1), { signal: abort.signal });
    await clock.advance(50);
    expect(clock.pendingTimers).toBe(1);
    abort.abort();
    // An attempt ran, and may have had an effect.
    expect(await errorOf(call)).toMatchObject({
      type: "cancelled",
      stage: "executing",
    });
    expect(clock.pendingTimers).toBe(0);
    await clock.advance(1_000);
    expect(calls).toHaveLength(1);
  });

  it("never starts with an aborted signal", async () => {
    const { calls, clock, task } = flaky(1);
    expect(
      await errorOf(
        withRetry(task, { clock })(item(1), { signal: AbortSignal.abort() }),
      ),
    ).toMatchObject({ type: "cancelled", stage: "pre-admission" });
    expect(calls).toEqual([]);
  });

  // RD-008, D-250: a controller that closes ends the retry
  it("does not retry a closed controller", async () => {
    const { clock, task } = flaky(99);
    const controller = createRateController({ concurrency: 1, clock });
    const call = withRetry(controller.wrap(task), { classify: always, clock })(
      item(1),
    );
    await settle();
    await controller.close().orThrow();
    await clock.advance(1_000);
    expect(await errorOf(call)).toMatchObject({ type: "controller-closed" });
  });

  it("does not retry after the caller's start deadline", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    void run(item(1));
    const call = withRetry(run, { classify: always, clock })(item(2), {
      startDeadline: startWithin(milliseconds(50)),
    });
    await clock.advance(1_000);
    expect(await errorOf(call)).toMatchObject({ type: "timed-out" });
    expect(task.started).toEqual([1]);
  });

  it("does not apply the start deadline to retries of a call that started", async () => {
    const { calls, clock, task } = flaky(3);
    const controller = createRateController({ concurrency: 1, clock });
    const call = withRetry(controller.wrap(task), { clock })(item(1), {
      startDeadline: startWithin(milliseconds(10)),
    });
    await clock.advance(1_000);
    expect((await call).ok).toBe(true);
    expect(calls).toHaveLength(3);
  });
});

describe("with a controller", () => {
  // RD-013, RD-014: every attempt takes a new slot, and the wait holds none
  it("holds no slot while waiting", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    const call = withRetry(run, { clock })(item(1), { id: "job" });
    task.fail(1, new Error("boom"));
    await settle();
    expect(controller.snapshot().inFlight).toBe(0);
    void run(item(2));
    expect(task.started).toEqual([1, 2]);
    await clock.advance(100);
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });
    task.succeed(2);
    await settle();
    task.succeed(1);
    expect((await call).ok).toBe(true);
    expect(controller.snapshot().totals.started).toBe(3);
  });

  // D-261: the other order is allowed, and holds one slot throughout
  it("holds one slot when the controller wraps the retry", async () => {
    const { calls, clock, task } = flaky(3);
    const controller = createRateController({ concurrency: 1, clock });
    const run = controller.wrapResult(withRetry(task, { clock }));
    const call = run(item(1));
    await clock.advance(150);
    expect(calls).toHaveLength(2);
    expect(controller.snapshot()).toMatchObject({
      inFlight: 1,
      totals: { started: 1 },
    });
    await clock.advance(100);
    expect(await call.orThrow()).toBe("done");
  });

  // RD-017..RD-020 are Blocked in the matrix. These pin our choice.
  it.each([
    [undefined, [1, 2, 3, 1]],
    [{ type: "none" }, [1, 2, 3, 1]],
    [{ type: "full" }, [1, 2, 1, 3]],
    [{ type: "probabilistic", probability: 0.6 }, [1, 2, 1, 3]],
    [{ type: "probabilistic", probability: 0.4 }, [1, 2, 3, 1]],
  ] as const)("queues a retry by %o", async (retryPriority, order) => {
    const clock = new VirtualClock();
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    void withRetry(run, { clock, random: () => 0.5, retryPriority })(item(1));
    void run(item(2));
    void run(item(3));
    task.fail(1, new Error("boom"));
    await clock.advance(100);
    for (const id of order.slice(1)) {
      task.succeed(id);
      await settle();
    }
    expect(task.started).toEqual(order);
  });

  it("keeps map gradual, and retries its items", async () => {
    const clock = new VirtualClock();
    const controller = createRateController({
      concurrency: 2,
      maxQueued: 4,
      clock,
    });
    const failed = new Set<number>();
    const run = withRetry(
      controller.wrap(({ id }: Item) => {
        if (id % 3 === 0 && !failed.has(id)) {
          failed.add(id);
          throw new Error("boom");
        }
        return id;
      }),
      { clock },
    );
    const calls = run.map(Array.from({ length: 30 }, (_, id) => item(id)));
    await clock.advance(1_000);
    const values = (await Promise.all(calls)).map((it) => it.orThrow());
    expect(values).toEqual(Array.from({ length: 30 }, (_, id) => id));
  });
});

describe("options", () => {
  it("maps an uncontrolled function at once and cancels together", async () => {
    const clock = new VirtualClock();
    const task = new ManualTask();
    const abort = new AbortController();
    const run = withRetry(task.run, { clock });
    const calls = run.map([item(1), item(2)], { signal: abort.signal });
    await settle();
    task.succeed(1);
    await settle();
    abort.abort();
    expect((await Promise.all(calls)).map((it) => it.ok)).toEqual([
      true,
      false,
    ]);
    expect(() => run.map([item(1)], { id: "x" } as never)).toThrow(/map/);
  });

  it.each([
    { priority: 1 },
    { cost: 2 },
    { startDeadline: startWithin(seconds(1)) },
    { signal: "stop" },
    { id: "" },
  ])("refuses %o without a queue", async (options) => {
    const { calls, clock, task } = flaky(1);
    expect(
      await errorOf(withRetry(task, { clock })(item(1), options as never)),
    ).toMatchObject({ type: "invalid-call-options" });
    expect(calls).toEqual([]);
  });

  it.each<[RegExp, object]>([
    [/attempts/, { attempts: 0 }],
    [/delay/, { delay: -1 }],
    [/either delay or backoff/, { delay: 1, backoff: () => 1 }],
    [/backoff/, { backoff: 5 }],
    [/classify/, { classify: 5 }],
    [/onEvent/, { onEvent: 5 }],
    [/onListenerError/, { onListenerError: 5 }],
    [/attempts/, { retries: 5 }],
    [/retryPriority\.type/, { retryPriority: { type: "high" } }],
    [
      /probability/,
      { retryPriority: { type: "probabilistic", probability: 2 } },
    ],
    [/wrapped by a controller/, { retryPriority: { type: "full" } }],
  ])("rejects an invalid configuration: %s", (message, options) => {
    expect(() => withRetry(() => 1, options)).toThrow(message);
  });

  it("cannot reorder shared jobs", () => {
    const controller = createRateController({ concurrency: 1 });
    const run = controller.wrap((_: Item) => 1, { shareJobBy: () => "a" });
    expect(() => withRetry(run, { retryPriority: { type: "full" } })).toThrow(
      /shareJobBy/,
    );
  });

  it("says why there is no order behind another retry", () => {
    const controller = createRateController({ concurrency: 1 });
    const options = { retryPriority: { type: "full" } } as const;
    expect(() =>
      withRetry(
        withRetry(() => 1),
        options,
      ),
    ).toThrow(/wrapped by a controller/);
    const ordered = withRetry(controller.wrap((_: Item) => 1));
    expect(() => withRetry(ordered, options)).not.toThrow();
    const shared = withRetry(
      controller.wrap((_: Item) => 1, { shareJobBy: () => "a" }),
    );
    expect(() => withRetry(shared, options)).toThrow(/shareJobBy/);
  });
});

describe("exponential backoff", () => {
  const curve = { base: milliseconds(100), max: seconds(1) };

  it("doubles up to the maximum", () => {
    const delays = [1, 2, 3, 4, 5, 2_000].map((attempt) =>
      exponentialBackoff({ ...curve, attempt }),
    );
    expect(delays).toEqual([100, 200, 400, 800, 1_000, 1_000]);
    expect(exponentialBackoff({ ...curve, attempt: 3, factor: 3 })).toBe(900);
  });

  it("spreads delays only when asked to", () => {
    expect(exponentialBackoff({ ...curve, attempt: 2, jitter: quarter })).toBe(
      50,
    );
    expect(
      exponentialBackoffPolicy(curve)({ attempt: 2, random: quarter }),
    ).toBe(200);
    expect(
      exponentialBackoffPolicy({ ...curve, jitter: true })({
        attempt: 2,
        random: quarter,
      }),
    ).toBe(50);
  });

  it.each([undefined, Number.NaN, 0, 1.5])("refuses attempt %s", (attempt) => {
    expect(() =>
      exponentialBackoff({ ...curve, attempt: attempt as never }),
    ).toThrow(/attempt/);
  });

  it.each([7, -1, Number.NaN, undefined])(
    "refuses a random source that returns %s",
    (share) => {
      expect(() =>
        exponentialBackoff({
          ...curve,
          attempt: 1,
          jitter: () => share as never,
        }),
      ).toThrow(/jitter/);
    },
  );

  it("reports a wrong curve when it is created", () => {
    expect(() =>
      exponentialBackoffPolicy({ ...curve, base: 0 as never }),
    ).toThrow(/base/);
    expect(() => exponentialBackoffPolicy({ ...curve, factor: 0.5 })).toThrow(
      /factor/,
    );
  });
});
