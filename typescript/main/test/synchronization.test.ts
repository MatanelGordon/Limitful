import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  type Duration,
  milliseconds,
  minutes,
  type RateControllerEvent,
  type RateControllerOptions,
  seconds,
  startWithin,
  type SynchronizationCapability,
  type SynchronizationScope,
  type ThroughputControllerOptions,
  type ThroughputRule,
} from "../src/index.js";
import {
  ALL_CAPABILITIES,
  answerOf,
  ScriptedScope,
} from "./support/scripted-scope.js";
import { item, type Item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setupRate(
  options: Partial<RateControllerOptions> = {},
  scope = new ScriptedScope(),
) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 2,
    clock,
    synchronization: scope,
    ...options,
  });
  const task = new ManualTask();
  const recorded = recordEvents<RateControllerEvent>(controller);
  return {
    clock,
    controller,
    run: controller.wrap(task.run),
    scope,
    task,
    ...recorded,
  };
}

function setupThroughput(
  options: Partial<ThroughputControllerOptions> = {},
  clock = new VirtualClock(),
  scope = new ScriptedScope(
    createInMemorySynchronization({ clock }).scope("rate"),
  ),
) {
  const controller = createThroughputController({
    limit: 2,
    per: minutes(1),
    strategy: { type: "sliding-window" },
    clock,
    synchronization: scope,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, run: controller.wrap(task.run), scope, task };
}

const createGrouped = (synchronization: SynchronizationScope) =>
  createGroupedRateController({
    groups: { free: { concurrency: 1 }, paid: { concurrency: 2 } },
    groupBy: ({ id }: Item) => (id < 10 ? "free" : "paid"),
    globalConcurrency: 2,
    synchronization,
  });

const without = (...names: SynchronizationCapability[]) => {
  const scope = new ScriptedScope();
  scope.capabilities = new Set(
    ALL_CAPABILITIES.filter((it) => !names.includes(it)),
  );
  return scope;
};

describe("configuration", () => {
  const creators = {
    RateController: (synchronization: SynchronizationScope) =>
      createRateController({ concurrency: 1, synchronization }),
    GroupedRateController: createGrouped,
    ThroughputController: (synchronization: SynchronizationScope) =>
      createThroughputController({
        limit: 1,
        per: minutes(1),
        strategy: { type: "fixed-window" },
        synchronization,
      }),
  };
  const required = [
    ["RateController", "atomic-concurrency-claim"],
    ["RateController", "idempotent-identities"],
    ["RateController", "leases"],
    ["GroupedRateController", "atomic-grouped-claim"],
    ["GroupedRateController", "idempotent-identities"],
    ["GroupedRateController", "leases"],
    ["ThroughputController", "atomic-throughput-reservation"],
    ["ThroughputController", "authoritative-time"],
    ["ThroughputController", "idempotent-identities"],
    ["ThroughputController", "configuration-epoch"],
  ] as const;

  // SP-003, SP-004, SP-013, SP-014
  it.each(required)("%s refuses an accurate scope without %s", (name, it_) => {
    const scope = without(it_);
    expect(() => creators[name](scope)).toThrow(
      new RegExp(`${name} .*"scripted".*does not declare: ${it_}\\.`),
    );
    expect(scope.listeners).toBe(0);
  });

  // SP-020
  it.each(["accurate", "loose", "in-process"] as const)(
    "needs membership and health from a scope that is %s",
    (mode) => {
      const scope = without("membership", "health-and-degradation");
      scope.mode = mode;
      for (const create of Object.values(creators)) {
        expect(() => create(scope)).toThrow(
          /membership, health-and-degradation/,
        );
      }
    },
  );

  // A loose scope needs nothing else
  it("asks nothing more of a loose scope", () => {
    const scope = new ScriptedScope();
    scope.mode = "loose";
    scope.capabilities = new Set(["membership", "health-and-degradation"]);
    for (const create of Object.values(creators)) {
      expect(() => create(scope)).not.toThrow();
    }
  });

  // SP-005
  it("does not count a conditional capability", () => {
    const scope = without("atomic-concurrency-claim");
    scope.capabilities = new Set([
      ...scope.capabilities,
      "atomic-concurrency-claim-except-failover" as SynchronizationCapability,
    ]);
    expect(() => creators.RateController(scope)).toThrow(
      /does not declare: atomic-concurrency-claim/,
    );
  });

  it.each([
    [null, /must be a scope/],
    ["payments", /must be a scope/],
    [createInMemorySynchronization(), /synchronization\.claim/],
    [Object.assign(new ScriptedScope(), { mode: "exact" }), /mode must be/],
    [
      Object.assign(new ScriptedScope(), { capabilities: ["leases"] }),
      /must be a Set/,
    ],
  ])("refuses %s as a scope", (scope, message) => {
    expect(() => creators.RateController(scope as never)).toThrow(message);
  });

  it("refuses a manual quota, which nothing could fill up", async () => {
    const quota = { type: "manual", capacity: 5, initialCredits: 5 } as const;
    expect(() => setupThroughput({ quota })).toThrow(/adjustQuota/);
    const { controller } = setupThroughput();
    const updated = await controller.update({
      limit: 2,
      per: minutes(1),
      strategy: { type: "sliding-window" },
      quota,
    });
    expect(updated).toMatchObject({
      ok: false,
      error: { type: "invalid-update" },
    });
  });
});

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

describe("losing the scope", () => {
  const failures = {
    "throws at once": () => {
      throw new Error("down");
    },
    rejects: () => Promise.reject(new Error("down")),
    "returns an error": () =>
      Promise.resolve({
        ok: false,
        error: { type: "synchronization-failed", cause: new Error("down") },
      }),
    "returns nothing": () => undefined,
    "returns an unknown decision": () => answerOf({ type: "maybe" } as never),
    "grants without a claim": () => answerOf({ type: "granted" } as never),
    "denies without a reason": () => answerOf({ type: "denied" } as never),
    "denies with an invalid delay": () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: Number.NaN as Duration },
      }),
  };
  // SP-018, SP-030: the application keeps running on a finite share
  it.each(Object.entries(failures))(
    "continues on the local share if a claim %s",
    async (_name, fail) => {
      const scope = new ScriptedScope();
      scope.instances = 3;
      scope.onClaim = fail;
      const { controller, run, task } = setupRate({ concurrency: 9 }, scope);
      for (let id = 0; id < 9; id++) void run(item(id));
      await settle();
      expect(task.started).toHaveLength(3);
      expect(controller.snapshot().synchronization).toMatchObject({
        health: "degraded",
        instances: 3,
      });
      // Nobody knows whether the lost answer was a grant, so it is given back.
      for (let round = 0; round < 3; round++) {
        task.succeedAll();
        await settle();
      }
      expect(task.started).toHaveLength(9);
      expect(task.peak).toBe(3);
      const released = new Set(
        scope.releases.map((it) => it.request.identity.reservation),
      );
      expect(released.size).toBe(scope.claims.length);
    },
  );

  // SP-010, SP-011
  it("announces the loss once, and the recovery", async () => {
    const { controller, events, run, scope, task } = setupRate();
    scope.instances = 2;
    const healthEvents = () =>
      events.filter((it) => /degraded|recovered/.test(it.type));
    scope.onClaim = failures["throws at once"];
    void run(item(1));
    await settle();
    void run(item(2));
    await settle();
    expect(healthEvents()).toEqual([
      expect.objectContaining({
        type: "synchronization-degraded",
        controllerId: controller.id,
        instances: 2,
      }),
    ]);
    const error = expect.objectContaining({ message: "down" }) as unknown;
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "synchronization-failed",
        operation: "claim",
        error,
      }),
    );

    scope.onClaim = undefined;
    task.succeedAll();
    await settle();
    expect(healthEvents().at(-1)).toMatchObject({
      type: "synchronization-recovered",
    });
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "healthy",
    });
  });

  it("follows the health that the scope reports", async () => {
    const { controller, run, scope, types } = setupRate();
    scope.setHealth("degraded");
    scope.signal();
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "degraded",
    });
    void run(item(1));
    await settle();
    scope.setHealth("healthy");
    expect(types().filter((it) => it.startsWith("synchronization"))).toEqual([
      "synchronization-degraded",
      "synchronization-recovered",
    ]);
  });

  it("counts work that the scope granted before it was lost", async () => {
    const scope = new ScriptedScope();
    scope.instances = 2;
    const { run, task } = setupRate({ concurrency: 4 }, scope);
    for (let id = 0; id < 3; id++) void run(item(id));
    await settle();
    expect(task.running).toBe(3);
    scope.onClaim = failures.rejects;
    for (let id = 3; id < 6; id++) void run(item(id));
    await settle();
    expect(task.running).toBe(3);
    task.succeed(0);
    await settle();
    // Two still run, which is the whole share.
    expect(task.running).toBe(2);
    task.succeed(1);
    await settle();
    expect(task.running).toBe(2);
  });

  it("returns a claim although releasing it fails", async () => {
    const { controller, events, run, scope, task } = setupRate({
      concurrency: 1,
    });
    scope.onRelease = () => {
      throw new Error("down");
    };
    void run(item(1));
    await settle();
    task.succeed(1);
    await settle();
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "synchronization-failed",
        operation: "release",
      }),
    );
    expect(controller.snapshot().inFlight).toBe(0);
    await controller.close().orThrow();
  });

  it("keeps working if the snapshot throws or is nonsense", async () => {
    const { controller, run, scope, task } = setupRate();
    for (const snapshot of [
      () => {
        throw new Error("down");
      },
      () => undefined,
      () => ({ instances: Number.NaN }),
    ]) {
      scope.snapshot = snapshot as never;
      expect(controller.snapshot().synchronization).toMatchObject({
        type: "coordinated",
        health: "degraded",
      });
    }
    void run(item(1));
    await settle();
    expect(task.started).toEqual([1]);
  });

  it("continues after the provider has been closed first", async () => {
    const provider = createInMemorySynchronization();
    const { controller, run, task, types } = setupRate({
      concurrency: 1,
      synchronization: provider.scope("x"),
    });
    void run(item(1));
    void run(item(2));
    await settle();
    await provider.close().orThrow();
    expect(types()).toContain("synchronization-degraded");
    task.succeed(1);
    await settle();
    expect(task.started).toEqual([1, 2]);
    task.succeed(2);
    await controller.close().orThrow();
  });
});

const perMinute = (limit: number): ThroughputRule => ({
  limit,
  per: minutes(1),
  strategy: { type: "sliding-window" },
});

describe("a throughput controller with a scope", () => {
  it("shares its credits and continues when they come back", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const [first, second] = [1, 2].map(() =>
      setupThroughput({}, clock, new ScriptedScope(provider.scope("api"))),
    ) as [
      ReturnType<typeof setupThroughput>,
      ReturnType<typeof setupThroughput>,
    ];
    void first.run(item(1));
    void second.run(item(2));
    await settle();
    void first.run(item(3));
    void second.run(item(4));
    await clock.advance(59_999);
    expect(first.task.started).toEqual([1]);
    expect(second.task.started).toEqual([2]);
    await clock.advance(1);
    expect(first.task.started).toEqual([1, 3]);
    expect(second.task.started).toEqual([2, 4]);
  });

  it("never returns the credits of a job that started", async () => {
    const { controller, run, scope, task } = setupThroughput();
    void run(item(1));
    await settle();
    task.fail(1, new Error("no"));
    await settle();
    await controller.close().orThrow();
    expect(scope.releases).toEqual([]);
  });

  it("returns the credits of a job that was cancelled while asking", async () => {
    const { run, scope, task } = setupThroughput();
    scope.isPaused = true;
    const cancel = new AbortController();
    void run(item(1), { cost: 2, signal: cancel.signal });
    await settle();
    cancel.abort();
    scope.isPaused = false;
    scope.answer();
    await settle();
    void run(item(2), { cost: 2 });
    await settle();
    expect(task.started).toEqual([2]);
  });

  // SP-019
  it("continues at its share of the rate, not the full rate", async () => {
    const { clock, run, scope, task } = setupThroughput({ limit: 8 });
    scope.instances = 4;
    scope.onClaim = () => {
      throw new Error("down");
    };
    for (let id = 0; id < 20; id++) void run(item(id));
    await settle();
    expect(task.started).toHaveLength(2);
    await clock.advance(60_000);
    expect(task.started).toHaveLength(4);
  });

  it("counts credits spent before the scope was lost", async () => {
    const { run, scope, task } = setupThroughput({ limit: 8 });
    scope.instances = 4;
    for (let id = 0; id < 4; id++) void run(item(id));
    await settle();
    expect(task.started).toHaveLength(4);
    scope.onClaim = () => undefined;
    void run(item(9));
    await settle();
    expect(task.started).toHaveLength(4);
  });

  // SP-015
  it("sends a rising epoch with every update", async () => {
    const { clock, controller, run, scope, task } = setupThroughput();
    void run(item(1));
    await settle();
    await controller
      .update({
        limit: 3,
        per: minutes(1),
        strategy: { type: "sliding-window" },
      })
      .orThrow();
    void run(item(2));
    await settle();
    expect(scope.claims.at(-1)).toMatchObject({ epoch: 2, rule: { limit: 3 } });
    expect(task.started).toEqual([1, 2]);
    await clock.advance(60_000);
    for (let id = 3; id < 7; id++) void run(item(id));
    await settle();
    expect(task.started).toEqual([1, 2, 3, 4, 5]);
  });

  it("refuses an update that a job the scope is deciding on could not meet", async () => {
    const { controller, run, scope } = setupThroughput();
    scope.isPaused = true;
    void run(item(1), { cost: 2 });
    await settle();
    const result = await controller.update({
      limit: 1,
      per: minutes(1),
      strategy: { type: "sliding-window" },
    });
    expect(result).toMatchObject({
      ok: false,
      error: { type: "queued-cost-too-high", cost: 2, maxCost: 1 },
    });
  });

  // SP-015
  it("gives up its rule when it closes, however often it was updated", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const connect = (limit: number) =>
      setupThroughput(
        { limit },
        clock,
        new ScriptedScope(provider.scope("api")),
      );
    const first = connect(5);
    await first.controller.update(perMinute(6)).orThrow();
    await first.controller.update(perMinute(9)).orThrow();
    void first.run(item(0));
    await settle();
    first.task.succeed(0);
    await first.controller.close().orThrow();
    expect(first.scope.forgotten).toContain(first.controller.id);
    await clock.advance(60_000);

    const [second, third] = [connect(2), connect(2)];
    for (let id = 1; id < 4; id++) {
      void second.run(item(id));
      void third.run(item(id));
    }
    await settle();
    const started = [...second.task.started, ...third.task.started];
    expect(started).toHaveLength(2);
  });

  // SP-015
  it("raises the limit once every controller has it, also if one is idle", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const [busy, idle] = [1, 2].map(() =>
      setupThroughput(
        { limit: 1 },
        clock,
        new ScriptedScope(provider.scope("api")),
      ),
    ) as [
      ReturnType<typeof setupThroughput>,
      ReturnType<typeof setupThroughput>,
    ];
    void idle.run(item(0));
    await settle();
    await busy.controller.update(perMinute(3)).orThrow();
    for (let id = 1; id < 9; id++) void busy.run(item(id));
    await clock.advance(60_000);
    expect(busy.task.started).toEqual([1]);

    await idle.controller.update(perMinute(3)).orThrow();
    await clock.advance(60_000);
    expect(busy.task.started).toEqual([1, 2, 3, 4]);
  });

  it("finishes closing although the scope cannot forget its rule", async () => {
    const { controller, scope } = setupThroughput();
    const { types } = recordEvents(controller);
    scope.forgetRule = () => {
      throw new Error("gone");
    };
    await controller.close().orThrow();
    expect(types()).toContain("synchronization-failed");
  });

  it("lets only the scope pace starts", async () => {
    const { clock, run, task } = setupThroughput({
      limit: 10,
      minimumStartSpacing: milliseconds(100),
    });
    for (let id = 0; id < 5; id++) void run(item(id));
    await clock.advance(400);
    expect(task.started).toHaveLength(5);
  });

  it("says that it cannot adjust a shared quota", async () => {
    const { controller } = setupThroughput({
      quota: { type: "reset", capacity: 5, credits: 5, every: minutes(1) },
    });
    expect(
      await controller.adjustQuota({ type: "add", credits: 1 }),
    ).toMatchObject({ ok: false, error: { type: "quota-is-shared" } });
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

/** A small generator, so that a failure can be repeated from its seed. */
const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
};

describe("under random load", () => {
  // SP-029, LC-007
  it.each(Array.from({ length: 30 }, (_, seed) => seed + 1))(
    "keeps the limit and leaks nothing (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const clock = new VirtualClock();
      const provider = createInMemorySynchronization({ clock });
      const outcomes: Promise<unknown>[] = [];
      let submitted = 0;
      let running = 0;
      let peak = 0;
      const processes = [1, 2, 3].map(() => {
        const scope = new ScriptedScope(provider.scope("x"));
        const { controller, task } = setupRate(
          { clock, concurrency: 4, queueWaitTimeout: seconds(3) },
          scope,
        );
        const run = controller.wrap(async (input: Item, context) => {
          peak = Math.max(peak, ++running);
          try {
            return await task.run(input, context);
          } finally {
            running--;
          }
        });
        return { controller, run, scope, task };
      });
      const cancels: AbortController[] = [];
      for (let step = 0; step < 300; step++) {
        const process = processes[random(3)];
        if (process === undefined) continue;
        const { run, scope, task } = process;
        const action = random(10);
        if (action < 4) {
          const cancel = new AbortController();
          cancels.push(cancel);
          outcomes.push(run(item(submitted++), { signal: cancel.signal }));
        } else if (action < 5) cancels[random(cancels.length)]?.abort();
        else if (action < 7) {
          task.succeedAll();
        } else if (action < 8) scope.isPaused = !scope.isPaused;
        else if (action < 9) scope.answer();
        else await clock.advance(random(1_000));
        if (random(2) === 0) await settle();
      }
      const closing = processes.map(({ controller }) =>
        controller.close({ mode: random(2) ? "drain" : "cancel-pending" }),
      );
      for (let round = 0; round < 200; round++) {
        for (const { scope, task } of processes) {
          scope.isPaused = false;
          scope.answer();
          task.succeedAll();
        }
        await clock.advance(10);
      }
      await Promise.all(closing);
      expect(await Promise.all(outcomes)).toHaveLength(submitted);
      expect(peak).toBeLessThanOrEqual(4);
      expect(peak).toBeGreaterThan(1);
      for (const { controller, scope } of processes) {
        expect(scope.held).toBe(0);
        expect(scope.listeners).toBe(0);
        const { accepted, cancelled, failed, succeeded, timedOut } =
          controller.snapshot().totals;
        expect(succeeded + cancelled + timedOut + failed).toBe(accepted);
      }
      expect(clock.pendingTimers).toBe(0);
    },
  );

  // SP-030
  it.each(Array.from({ length: 15 }, (_, seed) => seed + 1))(
    "survives a scope that fails at random (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const scope = new ScriptedScope();
      const claim = scope.claim;
      scope.claim = (request, options) => {
        const answer = claim(request, options);
        if (random(3) > 0) return answer;
        // The backend has decided, but the answer is lost on the way.
        return answer.then(() => {
          throw new Error("lost");
        }) as never;
      };
      const { controller } = setupRate({ concurrency: 4 }, scope);
      let running = 0;
      let peak = 0;
      const run = controller.wrap(async () => {
        peak = Math.max(peak, ++running);
        for (let turn = random(20); turn > 0; turn--) await Promise.resolve();
        running--;
      });
      const calls = Array.from({ length: 100 }, (_, id) => run({ id }));
      const results = await Promise.all(calls);
      expect(results.every((it) => it.ok)).toBe(true);
      expect(peak).toBe(4);
      await controller.close().orThrow();
      expect(scope.held).toBe(0);
    },
  );
});
