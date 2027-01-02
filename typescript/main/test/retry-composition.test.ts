import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  createRateController,
  milliseconds,
  type OutcomeClass,
  type RetryEvent,
  startWithin,
  withRetry,
} from "../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const always = (): OutcomeClass => ({ type: "transient-failure" });

/** A controller with one slot and one queue place, both taken by calls 1 and 2. */
function full() {
  const clock = new VirtualClock(0);
  const controller = createRateController({
    concurrency: 1,
    maxQueued: 1,
    clock,
  });
  const task = new ManualTask();
  const run = controller.wrap(task.run);
  void run(item(1));
  void run(item(2));
  const free = async (): Promise<void> => {
    for (const id of [1, 2]) {
      task.succeed(id);
      await settle();
    }
  };
  return { clock, controller, free, run, task };
}

/** A controller that fails its first calls. */
function failing(times: number) {
  const clock = new VirtualClock(0);
  const controller = createRateController({ concurrency: 1, clock });
  const calls: number[] = [];
  const run = controller.wrap(({ id }: Item) => {
    calls.push(clock.now());
    if (calls.length <= times) throw new Error(`boom ${calls.length}`);
    return id;
  });
  return { calls, clock, controller, run };
}

describe("a start deadline", () => {
  it("ends a call whose next attempt would be too late", async () => {
    const { clock, free, run, task } = full();
    const events: RetryEvent<object>[] = [];
    const call = withRetry(run, {
      clock,
      classify: always,
      onEvent: (event) => events.push(event),
    })(item(3), { id: "late", startDeadline: startWithin(milliseconds(50)) });
    await settle();
    await free();
    // It is certain at once, so nothing is left to wait for.
    expect(clock.pendingTimers).toBe(0);
    expect(await call).toMatchObject({
      error: { type: "deadline-unreachable", jobId: "late" },
    });
    await clock.advance(1_000);
    expect(task.started).toEqual([1, 2]);
    expect(events).toMatchObject([
      { attempt: 1, error: { type: "queue-full" }, nextDelay: undefined },
    ]);
  });

  it("still allows every attempt that is in time", async () => {
    const { clock, free, run, task } = full();
    const call = withRetry(run, {
      clock,
      classify: always,
      delay: milliseconds(20),
    })(item(3), { startDeadline: startWithin(milliseconds(50)) });
    await clock.advance(30);
    await free();
    await clock.advance(10);
    expect(task.started).toEqual([1, 2, 3]);
    task.succeed(3);
    expect((await call).ok).toBe(true);
  });

  it("is over when the timer of the wait fires too late", async () => {
    const { clock, free, run, task } = full();
    const call = withRetry(run, {
      clock,
      classify: always,
      delay: milliseconds(40),
    })(item(3), { startDeadline: startWithin(milliseconds(50)) });
    await settle();
    await free();
    clock.skip(60);
    await clock.advance(0);
    expect(await call).toMatchObject({
      error: { type: "timed-out", stage: "pre-admission" },
    });
    expect(task.started).toEqual([1, 2]);
  });

  it("also counts while an inner retry only met refusals", async () => {
    const { clock, free, run, task } = full();
    const inner = withRetry(run, { clock, classify: always, attempts: 1 });
    const call = withRetry(inner, { clock, classify: always })(item(3), {
      startDeadline: startWithin(milliseconds(50)),
    });
    await settle();
    await free();
    await clock.advance(1_000);
    expect(await call).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
    expect(task.started).toEqual([1, 2]);
  });

  it("also counts while a call found no group", async () => {
    const clock = new VirtualClock(0);
    let group = "missing";
    const controller = createGroupedRateController({
      groups: { a: { concurrency: 1 } },
      groupBy: (_: Item) => group as "a",
      clock,
    });
    const task = new ManualTask();
    const call = withRetry(controller.wrap(task.run), {
      clock,
      classify: always,
    })(item(1), { startDeadline: startWithin(milliseconds(50)) });
    await settle();
    group = "a";
    await clock.advance(1_000);
    expect(await call).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
    expect(task.started).toEqual([]);
  });

  it("is refused if it is not one, like the controller does", async () => {
    const { clock, run } = failing(0);
    expect(
      await withRetry(run, { clock })(item(1), {
        startDeadline: null as never,
      }),
    ).toMatchObject({ error: { type: "invalid-call-options" } });
  });
});

describe("errors that end every retry", () => {
  // RD-008, D-250: also when they come from a controller inside the task
  it.each(["wrapResult", "orThrow"])(
    "does not retry a closed inner controller through %s",
    async (how) => {
      const clock = new VirtualClock(0);
      const inner = createRateController({ concurrency: 1, clock });
      const outer = createRateController({ concurrency: 1, clock });
      const load = inner.wrap((_: Item) => 1);
      await inner.close();
      const run =
        how === "wrapResult"
          ? outer.wrapResult(load)
          : outer.wrap((input: Item) => load(input).orThrow());
      const events: unknown[] = [];
      const call = withRetry(run, {
        classify: always,
        clock,
        onEvent: (event) => events.push(event),
      })(item(1));
      await clock.advance(1_000);
      const error = {
        type: how === "wrapResult" ? "task-failed" : "task-threw",
      };
      expect(await call).toMatchObject({ error });
      expect(outer.snapshot().totals.started).toBe(1);
      // RD-012: the task ran and failed, so this is announced.
      expect(events).toMatchObject([
        { attempt: 1, error, nextDelay: undefined },
      ]);
    },
  );

  // D-250: an inner controller that closes is not the task's own doing
  it("does not retry after an inner shutdown", async () => {
    const clock = new VirtualClock(0);
    const inner = createRateController({ concurrency: 1, clock });
    const outer = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = outer.wrapResult(inner.wrap(task.run));
    const call = withRetry(run, { classify: always, clock })(item(1));
    await settle();
    void inner.close({ mode: "cancel-pending" });
    await clock.advance(1_000);
    expect(await call).toMatchObject({
      error: {
        type: "task-failed",
        cause: { type: "cancelled", reason: "shutdown" },
      },
    });
    expect(task.started).toEqual([1]);
  });

  // D-250: a dependency's own timeout is an ordinary failure while the caller is live
  it.each(["in a controller", "through a result", "through orThrow"])(
    "retries a cancellation that the task caused itself, %s",
    async (how) => {
      const clock = new VirtualClock(0);
      const inner = createRateController({ concurrency: 1, clock });
      const outer = createRateController({ concurrency: 1, clock });
      const load = inner.wrap(({ id }: Item) => id);
      let attempts = 0;
      const once = (input: Item) =>
        load(input, ++attempts < 3 ? { signal: AbortSignal.abort() } : {});
      const options = { clock };
      const run =
        how === "in a controller"
          ? withRetry(outer.wrapResult(once), options)
          : how === "through a result"
            ? withRetry(once, options)
            : withRetry((input: Item) => once(input).orThrow(), options);
      const call = run(item(1), { signal: new AbortController().signal });
      await clock.advance(1_000);
      expect(await call.orThrow()).toBe(1);
      expect(attempts).toBe(3);
    },
  );

  it("does not retry it once the call is cancelled too", async () => {
    const clock = new VirtualClock(0);
    const inner = createRateController({ concurrency: 1, clock });
    const abort = new AbortController();
    let attempts = 0;
    const call = withRetry(
      async (input: Item) => {
        attempts++;
        abort.abort();
        return inner.wrap((_: Item) => 1)(input, { signal: abort.signal });
      },
      { classify: always, clock },
    )(item(1), { signal: abort.signal });
    await clock.advance(1_000);
    expect(await call).toMatchObject({
      error: { type: "cancelled", reason: "caller" },
    });
    expect(attempts).toBe(1);
  });

  it("retries a domain error that only looks like one of them", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const run = controller.wrapResult((_: Item) => ({
      ok: false as const,
      error: { type: "cancelled" },
    }));
    const call = withRetry(run, { clock })(item(1));
    await clock.advance(1_000);
    expect(await call).toMatchObject({ error: { attempts: 3 } });
  });

  // RD-012: a cancellation is no failed attempt, with or without a controller
  it("does not announce them as failed attempts", async () => {
    for (const isControlled of [true, false]) {
      const clock = new VirtualClock(0);
      const controller = createRateController({ concurrency: 1, clock });
      const task = new ManualTask();
      const events: unknown[] = [];
      const options = { clock, onEvent: (it: unknown) => events.push(it) };
      const run = isControlled
        ? withRetry(controller.wrap(task.run), options)
        : withRetry(task.run, options);
      const abort = new AbortController();
      const call = run(item(1), { signal: abort.signal });
      await settle();
      abort.abort();
      expect(await call).toMatchObject({
        error: { type: "cancelled", stage: "executing" },
      });
      expect(events).toEqual([]);
    }
  });
});

describe("cancellation", () => {
  // RD-007: nothing ran yet, so nothing can have had an effect
  it("says that no task started if every attempt was refused", async () => {
    const { clock, run } = full();
    const abort = new AbortController();
    const call = withRetry(run, { clock, classify: always })(item(3), {
      signal: abort.signal,
    });
    await settle();
    abort.abort();
    expect(await call).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission" },
    });
  });

  // RD-007: a refusal that the task itself met does not mean that it never ran
  it("says that the task ran if it returned a refusal", async () => {
    const { clock, run } = full();
    for (const call of [
      withRetry((input: Item) => run(input), { clock, classify: always }),
      withRetry(
        withRetry((input: Item) => run(input), {
          clock,
          classify: () => ({ type: "ignore" }),
        }),
        { clock, classify: always },
      ),
    ]) {
      const abort = new AbortController();
      const result = call(item(3), { signal: abort.signal });
      await settle();
      abort.abort();
      expect(await result).toMatchObject({
        error: { type: "cancelled", stage: "executing" },
      });
    }
  });

  // RD-006
  it("ends a retry that is queued", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({ concurrency: 1, clock });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    const abort = new AbortController();
    const call = withRetry(run, { clock, classify: always })(item(1), {
      signal: abort.signal,
    });
    void run(item(2));
    task.fail(1, new Error("boom"));
    await clock.advance(100);
    expect(controller.snapshot().queued).toBe(1);
    abort.abort();
    expect(await call).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "caller" },
    });
    task.succeed(2);
    await clock.advance(1_000);
    expect(task.started).toEqual([1, 2]);
    expect(clock.pendingTimers).toBe(0);
  });

  // D-259
  it("ends every unfinished item of a controlled map", async () => {
    const clock = new VirtualClock(0);
    const controller = createRateController({
      concurrency: 2,
      maxQueued: 1,
      clock,
    });
    const task = new ManualTask();
    const abort = new AbortController();
    const calls = withRetry(controller.wrap(task.run), { clock }).map(
      [1, 2, 3, 4, 5].map(item),
      { signal: abort.signal },
    );
    task.succeed(1);
    await settle();
    // 1 is done, 2 waits for its retry, 3 and 4 run, 5 waits for room or is queued.
    task.fail(2, new Error("boom"));
    await settle();
    expect(task.started).toEqual([1, 2, 3, 4]);
    abort.abort();
    const results = await Promise.all(calls);
    expect(results[0]?.ok).toBe(true);
    for (const result of results.slice(1)) {
      expect(result).toMatchObject({
        error: { type: "cancelled", reason: "caller" },
      });
    }
    task.succeedAll();
    await clock.advance(1_000);
    expect(task.started).toEqual([1, 2, 3, 4]);
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("ids", () => {
  it("refuses an empty id, like the controller does", async () => {
    const { calls, clock, run } = failing(0);
    for (const call of [run, withRetry(run, { clock })]) {
      expect(await call(item(1), { id: "" })).toMatchObject({
        error: {
          type: "invalid-call-options",
          reason: expect.stringMatching("id must be") as string,
        },
      });
    }
    expect(calls).toEqual([]);
  });

  it("gives each item of a map one id for its jobs and events", async () => {
    const { clock, controller, run } = failing(2);
    const { events } = recordEvents(controller);
    const retries: RetryEvent<object>[] = [];
    const options = {
      clock,
      onEvent: (event: RetryEvent<object>) => retries.push(event),
    };
    // Twice, because an inner retry has to pass the id on.
    const calls = withRetry(withRetry(run, options), { clock }).map([
      item(1),
      item(2),
    ]);
    await clock.advance(1_000);
    expect((await Promise.all(calls)).every(({ ok }) => ok)).toBe(true);
    const started = events.flatMap((event) =>
      event.type === "job-started" ? [event.jobId] : [],
    );
    expect(started).toHaveLength(4);
    expect(new Set(started).size).toBe(2);
    expect(new Set(retries.map(({ callId }) => callId))).toEqual(
      new Set(started),
    );
  });
});
