import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  type Duration,
  milliseconds,
  seconds,
  startWithin,
} from "../src/index.js";
import { answerOf, ScriptedScope } from "./support/scripted-scope.js";
import {
  createGrouped,
  setupRate,
  setupThroughput,
} from "./support/synchronized.js";
import { item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

describe("a controller with a scope", () => {
  // SP-001, SP-002, SP-028
  it("leaves controllers without a scope alone", async () => {
    const coordinated = setupRate();
    const local = setupRate({ synchronization: undefined });
    void local.run(item(1));
    expect(local.task.started).toEqual([1]);
    expect(coordinated.scope.claims).toEqual([]);
    expect(local.controller.snapshot().synchronization).toEqual({
      type: "none",
    });
    expect(coordinated.controller.snapshot().synchronization).toEqual({
      type: "coordinated",
      mode: "accurate",
      health: "healthy",
      instances: 1,
    });
  });

  // SP-016, SP-017
  it("sends permission data only, with a new identity each time", async () => {
    const { controller, run, scope } = setupRate();
    void run(item(1), { id: "same" });
    void run(item(2), { id: "same" });
    await settle();
    expect(scope.claims).toEqual(
      [1, 2].map((reservation) => ({
        type: "concurrency",
        identity: { controllerId: controller.id, jobId: "same", reservation },
        limit: 2,
      })),
    );
  });

  it("describes grouped and throughput claims", async () => {
    const scope = new ScriptedScope();
    const grouped = createGrouped(scope).wrap(new ManualTask().run);
    void grouped(item(1));
    const rate = setupThroughput({ smooth: true });
    void rate.run(item(2), { cost: 2 });
    await settle();
    expect(scope.claims).toMatchObject([
      { type: "grouped-concurrency", group: "free", limit: 1, globalLimit: 2 },
    ]);
    expect(rate.scope.claims).toMatchObject([
      {
        type: "throughput",
        cost: 2,
        epoch: 1,
        rule: {
          limit: 2,
          per: 60_000,
          strategy: { type: "sliding-window" },
          smooth: true,
        },
      },
    ]);
  });

  // SP-027
  it("asks before every start and keeps a denied job in its queue", async () => {
    const backend = createInMemorySynchronization().scope("x");
    const first = setupRate({}, new ScriptedScope(backend));
    const second = setupRate({}, new ScriptedScope(backend));
    void first.run(item(1));
    void first.run(item(2));
    await settle();
    const call = second.run(item(3));
    await settle();
    expect(second.scope.claims).toHaveLength(1);
    expect(second.controller.snapshot()).toMatchObject({
      inFlight: 0,
      queued: 1,
    });

    first.task.succeed(1);
    await settle();
    expect(second.task.started).toEqual([3]);
    second.task.succeed(3);
    expect(await call).toMatchObject({ ok: true });
  });

  // SP-029
  it("never exceeds the limit together with other processes", async () => {
    const backend = createInMemorySynchronization().scope("x");
    let running = 0;
    let peak = 0;
    const calls = [1, 2, 3].flatMap(() => {
      const { controller } = setupRate(
        { concurrency: 5 },
        new ScriptedScope(backend),
      );
      const run = controller.wrap(async () => {
        peak = Math.max(peak, ++running);
        await settle();
        running--;
      });
      return Array.from({ length: 40 }, (_, id) => run({ id }));
    });
    const results = await Promise.all(calls);
    expect(results.every((it) => it.ok)).toBe(true);
    expect(peak).toBe(5);
  });

  // SP-024, SP-025: a loose scope is an in-memory one that divides the limit
  it("holds back until it is within a share that became smaller", async () => {
    let instances = 1;
    const provider = createInMemorySynchronization({
      share: (limit) => limit / instances,
    });
    const scope = new ScriptedScope(provider.scope("x"));
    scope.mode = "loose";
    const { run, task } = setupRate({ concurrency: 4 }, scope);
    for (let id = 0; id < 8; id++) void run(item(id));
    await settle();
    expect(task.running).toBe(4);

    instances = 2;
    task.succeed(0);
    task.succeed(1);
    await settle();
    expect(task.running).toBe(2);
    task.succeed(2);
    await settle();
    expect(task.running).toBe(2);

    instances = 1;
    scope.signal();
    await settle();
    expect(task.running).toBe(4);
  });

  it("does not let one busy controller starve another", async () => {
    const provider = createInMemorySynchronization();
    const order: string[] = [];
    const calls = ["a", "b"].flatMap((name) => {
      const { controller } = setupRate({
        concurrency: 1,
        synchronization: provider.scope("shared"),
      });
      const run = controller.wrap(async () => {
        order.push(name);
        await settle();
      });
      return Array.from({ length: 10 }, (_, id) => run({ id }));
    });
    await Promise.all(calls);
    const firstHalf = order.slice(0, 10).filter((it) => it === "b");
    expect(firstHalf.length).toBeGreaterThanOrEqual(3);
  });

  it("does not miss a signal that overtakes the denial", async () => {
    const { run, scope, task } = setupRate();
    scope.onClaim = () => {
      scope.onClaim = undefined;
      scope.signal();
      return answerOf({ type: "denied", retry: { type: "when-signalled" } });
    };
    void run(item(1));
    await settle();
    expect(task.started).toEqual([1]);
  });

  it("asks again after the delay the scope named, and not before", async () => {
    const { clock, run, scope, task } = setupRate();
    scope.onClaim = () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: seconds(5) },
      });
    void run(item(1));
    await settle();
    scope.onClaim = undefined;
    await clock.advance(4_999);
    expect(scope.claims).toHaveLength(1);
    await clock.advance(1);
    expect(task.started).toEqual([1]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not spin when the scope names no delay", async () => {
    const { clock, run, scope } = setupRate();
    scope.onClaim = () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: 0 as Duration },
      });
    void run(item(1));
    await settle();
    expect(scope.claims).toHaveLength(1);
    await clock.advance(10);
    expect(scope.claims.length).toBeLessThanOrEqual(12);
  });

  // SP-018: a message of a real backend can get lost
  it("asks again after five seconds if the signal never comes", async () => {
    const { clock, controller, run, scope, task } = setupRate();
    scope.onClaim = () =>
      answerOf({ type: "denied", retry: { type: "when-signalled" } });
    void run(item(1));
    await clock.advance(4_999);
    expect(scope.claims).toHaveLength(1);
    await clock.advance(1);
    expect(scope.claims).toHaveLength(2);
    scope.onClaim = undefined;
    const closing = controller.close();
    await clock.advance(5_000);
    expect(task.started).toEqual([1]);
    task.succeed(1);
    await closing.orThrow();
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not spin when the scope signals soon after every denial", async () => {
    const { clock, run, scope, task } = setupRate();
    scope.onClaim = () => {
      // A limit, so that a loop without end fails instead of hanging.
      if (scope.claims.length < 500) {
        void settle().then(() => scope.signal());
      }
      return answerOf({ type: "denied", retry: { type: "when-signalled" } });
    };
    void run(item(1));
    for (let round = 0; round < 1_000; round++) await settle();
    expect(scope.claims.length).toBeLessThan(100);
    scope.onClaim = undefined;
    await clock.advance(1);
    await settle();
    expect(task.started).toEqual([1]);
  });

  it("does not spin when the scope signals with every denial", async () => {
    const { clock, run, scope, task } = setupRate();
    scope.onClaim = () => {
      scope.signal();
      return answerOf({ type: "denied", retry: { type: "when-signalled" } });
    };
    void run(item(1));
    await settle();
    expect(scope.claims).toHaveLength(2);
    await clock.advance(10);
    expect(scope.claims.length).toBeLessThanOrEqual(12);
    scope.onClaim = undefined;
    await clock.advance(1);
    expect(task.started).toEqual([1]);
  });

  it("asks carefully after a denial instead of once per free slot", async () => {
    const backend = createInMemorySynchronization().scope("x");
    const other = setupRate({ concurrency: 100 }, new ScriptedScope(backend));
    for (let id = 0; id < 100; id++) void other.run(item(id));
    await settle();
    const { run, scope, task } = setupRate(
      { concurrency: 100 },
      new ScriptedScope(backend),
    );
    for (let id = 0; id < 100; id++) void run(item(id));
    await settle();
    const before = scope.claims.length;

    other.task.succeed(0);
    await settle();
    expect(task.started).toHaveLength(1);
    expect(scope.claims.length - before).toBeLessThanOrEqual(4);

    other.task.succeedAll();
    await settle();
    expect(task.started).toHaveLength(100);
  });

  it("claims no more than its own limit allows to run", async () => {
    const scope = new ScriptedScope();
    scope.isPaused = true;
    const { controller, run } = setupRate({ concurrency: 2 }, scope);
    for (let id = 0; id < 5; id++) void run(item(id));
    await settle();
    expect(scope.claims).toHaveLength(2);
    expect(controller.snapshot()).toMatchObject({ queued: 5, inFlight: 0 });
  });

  it("does not count jobs that ask the scope as queued ones", async () => {
    const { controller, run, scope, task } = setupRate({
      concurrency: 8,
      maxQueued: 2,
    });
    scope.isPaused = true;
    const calls = Array.from({ length: 11 }, (_, id) => run(item(id)));
    expect(await calls[10]).toMatchObject({ error: { type: "queue-full" } });
    await settle();
    expect(scope.claims).toHaveLength(8);
    expect(controller.snapshot().queued).toBe(10);
    scope.isPaused = false;
    scope.answer();
    await settle();
    expect(task.started).toHaveLength(8);
    expect(controller.snapshot().queued).toBe(2);
  });

  it("takes denied jobs back into a full queue, and no others", async () => {
    const backend = createInMemorySynchronization().scope("x");
    const other = setupRate({}, new ScriptedScope(backend));
    void other.run(item(8));
    void other.run(item(9));
    await settle();
    const scope = new ScriptedScope(backend);
    scope.isPaused = true;
    const options = { concurrency: 2, maxQueued: 1 };
    const { controller, run, task } = setupRate(options, scope);
    for (let id = 0; id < 3; id++) void run(item(id));
    await settle();
    scope.isPaused = false;
    scope.answer();
    await settle();
    expect(task.started).toEqual([]);
    expect(controller.snapshot().queued).toBe(3);
    expect(await run(item(3))).toMatchObject({ error: { type: "queue-full" } });

    other.task.succeedAll();
    await settle();
    expect(task.started).toEqual([0, 1]);
    task.succeedAll();
    await settle();
    expect(task.started).toEqual([0, 1, 2]);
  });

  it("does not claim to know when a call would start", async () => {
    const { controller, run } = setupRate();
    expect(controller.canStartNow()).toBe(true);
    expect(controller.estimateStart()).toEqual({ type: "unknown" });
    void run(item(1));
    void run(item(2));
    await settle();
    expect(controller.canStartNow()).toBe(false);
  });
});

describe("claims", () => {
  const ends = {
    success: (task: ManualTask) => task.succeed(1),
    failure: (task: ManualTask) => task.fail(1, new Error("no")),
  };
  it.each(Object.entries(ends))(
    "are returned after the task ends with %s",
    async (_name, end) => {
      const { run, scope, task } = setupRate();
      void run(item(1));
      await settle();
      expect(scope.held).toBe(1);
      expect(scope.releases).toEqual([]);
      end(task);
      await settle();
      expect(scope.held).toBe(0);
      expect(scope.releases).toHaveLength(1);
    },
  );

  it("are kept until a cancelled or timed-out task really ends", async () => {
    const { clock, run, scope, task } = setupRate({
      executionTimeout: seconds(1),
    });
    const cancel = new AbortController();
    const calls = [
      run(item(1), { signal: cancel.signal }),
      run(item(2)),
    ] as const;
    await settle();
    cancel.abort();
    await clock.advance(1_000);
    expect(await calls[0]).toMatchObject({ error: { type: "cancelled" } });
    expect(await calls[1]).toMatchObject({ error: { type: "timed-out" } });
    expect(scope.held).toBe(2);
    task.succeedAll();
    await settle();
    expect(scope.held).toBe(0);
  });

  const leave = {
    "the caller cancels": {
      options: {},
      call: (signal: AbortSignal) => ({ signal }),
      act: async (_: VirtualClock, cancel: AbortController) => cancel.abort(),
      error: { type: "cancelled", stage: "queued", reason: "caller" },
    },
    "the queue wait times out": {
      options: { queueWaitTimeout: seconds(1) },
      call: () => ({}),
      act: (clock: VirtualClock) => clock.advance(1_000),
      error: { type: "timed-out", stage: "queue-wait" },
    },
    "the start deadline passes": {
      options: {},
      call: () => ({ startDeadline: startWithin(seconds(1)) }),
      act: (clock: VirtualClock) => clock.advance(1_000),
      error: { type: "timed-out", stage: "queue-wait" },
    },
  } as const;
  it.each(Object.entries(leave))(
    "are returned if %s while the scope decides",
    async (_name, { act, call, error, options }) => {
      const { clock, controller, run, scope, task } = setupRate(options);
      scope.isPaused = true;
      const cancel = new AbortController();
      const result = run(item(1), call(cancel.signal));
      await settle();
      await act(clock, cancel);
      expect(await result).toMatchObject({ ok: false, error });
      expect(controller.snapshot().queued).toBe(0);

      scope.isPaused = false;
      scope.answer();
      await settle();
      expect(scope.releases).toHaveLength(1);
      expect(scope.held).toBe(0);
      expect(task.started).toEqual([]);
      // Nothing is left that would block the next calls.
      void run(item(2));
      void run(item(3));
      await settle();
      expect(task.started).toEqual([2, 3]);
    },
  );

  it("decide about a job that may only start at once", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 2 });
    scope.isPaused = true;
    const atOnce = { startDeadline: startWithin(seconds(0)) };
    void run(item(1), atOnce);
    await clock.advance(300);
    scope.isPaused = false;
    scope.answer();
    await settle();
    expect(task.started).toEqual([1]);

    scope.onClaim = () =>
      answerOf({ type: "denied", retry: { type: "when-signalled" } });
    expect(await run(item(2), atOnce)).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    scope.onClaim = undefined;
    scope.signal();
    void run(item(3));
    await settle();
    expect(task.started).toEqual([1, 3]);
    expect(await run(item(4), atOnce)).toMatchObject({
      error: { type: "deadline-unreachable" },
    });
  });

  // QA-011, LC-007
  it("do not keep a job waiting that may only start at once", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 2 });
    scope.isPaused = true;
    let outcome: unknown;
    void run(item(1), { startDeadline: startWithin(seconds(0)) }).then(
      (result) => (outcome = result),
    );
    await clock.advance(1_999);
    expect(outcome).toBeUndefined();
    await clock.advance(1);
    expect(outcome).toMatchObject({
      error: { type: "timed-out", stage: "queue-wait" },
    });
    scope.answer();
    await settle();
    expect(task.started).toEqual([]);
    expect(scope.held).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("do not start a job whose time ran out before a late timer", async () => {
    const { clock, run, scope, task } = setupRate({
      queueWaitTimeout: seconds(1),
    });
    scope.isPaused = true;
    const call = run(item(1));
    await settle();
    clock.skip(5_000);
    scope.answer();
    expect(await call).toMatchObject({ error: { type: "timed-out" } });
    await settle();
    expect(task.started).toEqual([]);
    expect(scope.held).toBe(0);
  });

  it("are not asked for if an event listener cancels the job first", async () => {
    const cancel = new AbortController();
    const { controller, run, scope, task } = setupRate();
    controller.subscribe((event) => {
      if (event.type === "job-queued") cancel.abort();
    });
    const call = run(item(1), { signal: cancel.signal });
    expect(await call).toMatchObject({ error: { type: "cancelled" } });
    await settle();
    expect(task.started).toEqual([]);
    expect(scope.held).toBe(0);
    void run(item(2));
    await settle();
    expect(task.started).toEqual([2]);
  });

  it("are returned if a listener cancels the job as it starts", async () => {
    const cancel = new AbortController();
    const { controller, run, scope, task } = setupRate();
    controller.subscribe((event) => {
      if (event.type === "job-started") cancel.abort();
    });
    await run(item(1), { signal: cancel.signal });
    await settle();
    expect(task.started).toEqual([]);
    expect(scope.held).toBe(0);
  });

  it("do not hold up a cheaper job once the denied one has left", async () => {
    const clock = new VirtualClock();
    const backend = createInMemorySynchronization({ clock }).scope("rate");
    const other = setupThroughput(
      { limit: 5 },
      clock,
      new ScriptedScope(backend),
    );
    const { run, task } = setupThroughput(
      { limit: 5 },
      clock,
      new ScriptedScope(backend),
    );
    void other.run(item(0), { cost: 3 });
    await settle();
    const cancel = new AbortController();
    void run(item(1), { cost: 4, signal: cancel.signal });
    await settle();
    void run(item(2), { cost: 1 });
    await settle();
    expect(task.started).toEqual([]);
    cancel.abort();
    await settle();
    expect(task.started).toEqual([2]);
  });
});

describe("denials and the fair turn", () => {
  // JO-011: a turn that is denied must come again
  it("do not starve a low priority", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 1 });
    let asked = 0;
    scope.onClaim = (request) =>
      answerOf(
        ++asked % 2 === 1
          ? { type: "granted", claim: { request, coordinated: true } }
          : {
              type: "denied",
              retry: { type: "after", delay: milliseconds(1) },
            },
      );
    void run(item(0));
    void run(item(1), { priority: -5 });
    for (let id = 2; id < 60; id++) void run(item(id), { priority: 5 });
    for (let turn = 0; turn < 30; turn++) {
      await clock.advance(1);
      task.succeedAll();
      await settle();
    }
    expect(task.started.length).toBeGreaterThan(20);
    expect(task.started).toContain(1);
  });
});

describe("denials that arrive together", () => {
  it("keep the time at which the cheapest job may ask again", async () => {
    const { clock, run, scope, task } = setupThroughput({ limit: 5 });
    scope.onClaim = (request) => {
      const cost = request.type === "throughput" ? request.cost : 1;
      const retry = { type: "after", delay: seconds(cost * 10) } as const;
      return answerOf({ type: "denied", retry });
    };
    void run(item(1), { cost: 1 });
    void run(item(2), { cost: 4 });
    await settle();
    expect(scope.claims).toHaveLength(2);
    scope.onClaim = undefined;
    await clock.advance(10_000);
    expect(task.started).toEqual([1, 2]);
  });
});

describe("closing", () => {
  // LC-007
  it("waits until every claim is returned, then lets go of the scope", async () => {
    const { controller, run, scope, task } = setupRate();
    let release!: () => void;
    scope.onRelease = () =>
      new Promise((resolve) => {
        release = () => resolve({ ok: true, value: undefined });
      });
    void run(item(1));
    await settle();
    let closed = false;
    const closing = controller.close().then(() => (closed = true));
    task.succeed(1);
    await settle();
    expect(closed).toBe(false);
    expect(scope.listeners).toBe(1);
    release();
    await closing;
    expect(scope.listeners).toBe(0);
  });

  it("drains jobs that the scope is still deciding on", async () => {
    const { controller, run, scope, task } = setupRate();
    scope.isPaused = true;
    const call = run(item(1));
    await settle();
    const closing = controller.close();
    scope.answer();
    await settle();
    task.succeed(1);
    expect(await call).toMatchObject({ ok: true });
    await closing.orThrow();
    expect(scope.held).toBe(0);
  });

  it("cancels pending claims and returns what was granted anyway", async () => {
    const { controller, run, scope, task } = setupRate();
    scope.isPaused = true;
    const calls = [1, 2, 3].map((id) => run(item(id)));
    await settle();
    expect(scope.signals.map((it) => it.aborted)).toEqual([false, false]);
    let closed = false;
    const closing = controller
      .close({ mode: "cancel-pending" })
      .then(() => (closed = true));
    for (const result of await Promise.all(calls)) {
      expect(result).toMatchObject({
        error: { type: "cancelled", reason: "shutdown" },
      });
    }
    expect(scope.signals.map((it) => it.aborted)).toEqual([true, true]);
    await settle();
    expect(closed).toBe(false);

    scope.answer();
    await closing;
    expect(task.started).toEqual([]);
    expect(scope.held).toBe(0);
    expect(scope.releases).toHaveLength(2);
  });

  it("releases a claim that failed because of the close, without an event", async () => {
    const { controller, run, scope, types } = setupRate();
    let fail!: () => void;
    scope.onClaim = () =>
      new Promise((_resolve, reject) => {
        fail = () => reject(new Error("aborted"));
      });
    void run(item(1));
    await settle();
    const closing = controller.close({ mode: "cancel-pending" });
    fail();
    await closing.orThrow();
    expect(scope.releases).toHaveLength(1);
    expect(types()).not.toContain("synchronization-failed");
  });

  it("finishes although unsubscribing throws", async () => {
    const { controller, events, scope } = setupRate();
    const broken = new ScriptedScope();
    broken.onChange = () => () => {
      throw new Error("gone");
    };
    await controller.close().orThrow();
    expect(scope.listeners).toBe(0);
    const second = setupRate({}, broken);
    await second.controller.close().orThrow();
    expect(events).not.toContainEqual(
      expect.objectContaining({ type: "synchronization-failed" }),
    );
    expect(second.events).toContainEqual(
      expect.objectContaining({
        type: "synchronization-failed",
        operation: "disconnect",
      }),
    );
  });
});

describe("a grouped controller with a scope", () => {
  // SP-014, SP-026
  it("shares group limits and the global limit", async () => {
    const provider = createInMemorySynchronization();
    const tasks = [new ManualTask(), new ManualTask()] as const;
    const [first, second] = tasks.map((task) =>
      createGrouped(provider.scope("groups")).wrap(task.run),
    );
    void first?.(item(1));
    await settle();
    void second?.(item(2));
    void second?.(item(11));
    await settle();
    // The free group is full, which does not hold up the paid one.
    expect(tasks[1].started).toEqual([11]);
    void first?.(item(12));
    await settle();
    expect(tasks[0].started).toEqual([1]);
    tasks[1].succeed(11);
    await settle();
    expect(tasks[0].started).toEqual([1, 12]);
    tasks[0].succeed(1);
    await settle();
    expect(tasks[1].started).toEqual([11, 2]);
  });
});
