import { describe, expect, it } from "vitest";
import { milliseconds, seconds, startWithin } from "../src/index.js";
import {
  call,
  type Options,
  perSecond,
  rate,
  setup,
  TTL,
} from "./support/dynamic-groups.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

describe("groups on demand", () => {
  // DGC-001, DGC-002, DGC-003, DGC-030, DGC-034
  it("creates one child per key and reuses it", async () => {
    const { configured, controller, ofType, run, task } = setup();
    const calls = [run(call(1)), run(call(2)), run(call(3, "b"))];
    expect(configured).toEqual(["a", "b"]);
    expect(task.started).toEqual([1, 3]);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 2,
      inFlight: 2,
      queued: 1,
    });
    task.succeed(1);
    await settle();
    task.succeedAll();
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
    expect(configured).toEqual(["a", "b"]);
    expect(ofType("group-created")).toMatchObject([
      { group: "a", policy: "rate", controllerId: controller.id },
      { group: "b", policy: "rate" },
    ]);
  });

  // DGC-003: the first call is still being routed when the second one arrives
  it("creates one child when a listener calls back during creation", async () => {
    const { configured, controller, run, task } = setup();
    let called = false;
    controller.subscribe((event) => {
      if (event.type !== "group-created" || called) return;
      called = true;
      void run(call(2));
    });
    void run(call(1));
    expect(configured).toEqual(["a"]);
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });
    await settle();
    expect(task.started).toHaveLength(1);
  });

  // DGC-004
  it("does not let a full group delay another", () => {
    const { run, task } = setup();
    for (const id of [1, 2, 3]) void run(call(id));
    void run(call(4, "b"));
    expect(task.started).toEqual([1, 4]);
  });

  // DGC-005
  it("runs the selector once per call, also in map", async () => {
    let selected = 0;
    const { finishAll, run } = setup({
      groupBy: ({ tenant }) => {
        selected++;
        return tenant;
      },
    });
    const results = run.map(Array.from({ length: 40 }, (_, id) => call(id)));
    for (let turn = 0; turn < 40; turn++) await finishAll();
    expect((await Promise.all(results)).every((it) => it.ok)).toBe(true);
    expect(selected).toBe(40);
  });

  // DGC-006
  it.each<[string, Partial<Options>]>([
    [
      "the selector throws",
      {
        groupBy: () => {
          throw new Error("boom");
        },
      },
    ],
    ["the selector returns no string", { groupBy: () => 5 as never }],
    [
      "the resolver throws",
      {
        configureGroup: () => {
          throw new Error("boom");
        },
      },
    ],
    ["the resolver returns nothing", { configureGroup: () => null as never }],
    ["the limit is invalid", { configureGroup: () => rate(0) }],
  ])("reports a resolution failure when %s", async (_, options) => {
    const { clock, controller, events, run, task } = setup(options);
    expect(await run(call(1), { id: "x" })).toMatchObject({
      error: { type: "group-resolution-failed", jobId: "x" },
    });
    expect(events).toMatchObject([
      { type: "job-rejected", reason: "group-resolution-failed", jobId: "x" },
    ]);
    expect(task.started).toEqual([]);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 0,
      totals: { accepted: 0, rejected: 1 },
    });
    expect(clock.pendingTimers).toBe(0);
  });

  it("refuses a resolver that calls its own group", async () => {
    let inner: Promise<unknown> | undefined;
    const { controller, run, task } = setup({
      configureGroup: () => {
        inner = run(call(2));
        return rate();
      },
    });
    void run(call(1));
    expect(await inner).toMatchObject({
      error: { type: "group-resolution-failed" },
    });
    expect(task.started).toEqual([1]);
    expect(controller.snapshot().activeGroups).toBe(1);
  });

  it("handles keys that are names of object members", () => {
    const { controller, run, task } = setup();
    for (const [id, key] of ["__proto__", "constructor", ""].entries()) {
      void run(call(id, key));
    }
    expect(task.started).toEqual([0, 1, 2]);
    expect(controller.snapshot().activeGroups).toBe(3);
  });
});

describe("known groups as data", () => {
  const table: Options["configureGroup"] = [
    { key: "a", config: rate(2) },
    { key: "b", config: perSecond(1) },
  ];

  it("creates only listed groups, when they are used", async () => {
    const { controller, run, task } = setup({
      configureGroup: table,
      unknownGroup: { type: "reject" },
    });
    expect(controller.snapshot().activeGroups).toBe(0);
    for (const id of [1, 2, 3]) void run(call(id));
    for (const id of [4, 5]) void run(call(id, "b"));
    expect(task.started).toEqual([1, 2, 4]);
    expect(await run(call(6, "c"), { id: "x" })).toMatchObject({
      error: { type: "unmatched-group", jobId: "x", group: "c" },
    });
    expect(controller.canStartNow({ group: "c" })).toBe(false);
  });

  it("reads the table once", () => {
    const config = { limit: 1, maxQueued: 10 };
    const { run, task } = setup({ configureGroup: [{ key: "a", config }] });
    config.limit = 5;
    for (const id of [1, 2]) void run(call(id));
    expect(task.started).toEqual([1]);
  });
});

describe("configuration", () => {
  // DGC-007, DGC-008, DGC-035
  it.each<[RegExp, object]>([
    [/idleTimeToLive/, { idleTimeToLive: undefined }],
    [/idleTimeToLive/, { idleTimeToLive: Infinity }],
    [/maxActiveGroups/, { maxActiveGroups: undefined }],
    [/maxActiveGroups/, { maxActiveGroups: Infinity }],
    [/groupBy/, { groupBy: "tenant" }],
    [/configureGroup/, { configureGroup: { a: rate() } }],
    [/configureGroup/, { configureGroup: [] }],
    [/globalConcurrency/, { globalConcurrency: 0 }],
    [/unknownGroup/, { unknownGroup: { type: "reject" } }],
    [
      /unknownGroup\.type/,
      {
        configureGroup: [{ key: "a", config: rate() }],
        unknownGroup: { type: "drop" },
      },
    ],
    [
      /"a" more than once/,
      {
        configureGroup: [
          { key: "a", config: rate() },
          { key: "a", config: rate() },
        ],
      },
    ],
    [
      /configureGroup\[0\]\.key/,
      { configureGroup: [{ key: 1, config: rate() }] },
    ],
    [
      /configureGroup\[0\]\.config\.maxQueued is required/,
      { configureGroup: [{ key: "a", config: { limit: 1 } }] },
    ],
  ])("is refused at creation: %s", (message, options) => {
    expect(() => setup(options)).toThrow(message);
  });

  // DGC-031, DGC-033, DGC-035
  it.each<[RegExp, object]>([
    [/maxQueued is required/, { limit: 1 }],
    [/strategy/, { limit: 1, per: seconds(1), maxQueued: 1 }],
    [/per/, { limit: 1, per: 0, maxQueued: 1, strategy: {} }],
    [/strategy.*per/, { ...rate(), strategy: { type: "sliding-window" } }],
    [/smooth.*per/, { ...rate(), smooth: true }],
    [/quota.*per/, { ...rate(), quota: {} }],
    [/minimumStartSpacing.*per/, { ...rate(), minimumStartSpacing: 5 }],
    [
      /manual/,
      {
        ...perSecond(),
        quota: { type: "manual", capacity: 1, initialCredits: 1 },
      },
    ],
    [/onListenerError/, { ...rate(), onListenerError: () => {} }],
    [/synchronization/, { ...rate(), synchronization: {} }],
    [/adaptive/, { ...rate(), adaptive: {} }],
  ])("is refused per group: %s", async (message, config) => {
    const { run } = setup({ configureGroup: () => config as never });
    const result = await run(call(1));
    expect(result).toMatchObject({
      error: { type: "group-resolution-failed" },
    });
    const cause =
      !result.ok && result.error.type === "group-resolution-failed"
        ? result.error.cause
        : undefined;
    expect(String(cause)).toMatch(message);
  });

  // DGC-024
  it("does nothing before the first call", async () => {
    const { clock, configured } = setup();
    await clock.advance(10 * TTL);
    expect(clock.pendingTimers).toBe(0);
    expect(configured).toEqual([]);
  });

  it("warns about groups, once per kind of problem", () => {
    const codes: string[] = [];
    const { controller, run } = setup({
      configureGroup: () => ({
        ...rate(5),
        overflow: { type: "wait", maxWaiting: "unbounded" },
      }),
      globalConcurrency: 2,
      onWarning: ({ code }) => codes.push(code),
    });
    expect(controller.warnings).toEqual([]);
    for (const id of [1, 2, 3]) void run(call(id, `t${id}`));
    expect(codes).toEqual(["unbounded-waiting", "group-limit-above-global"]);

    const known = setup({
      configureGroup: [{ key: "a", config: rate(5) }],
      globalConcurrency: 2,
    });
    expect(known.controller.warnings).toMatchObject([
      { code: "group-limit-above-global" },
    ]);
  });

  // DGC-009, DGC-035
  it("warns about limits that keep a group longer than its time to live", () => {
    const quota = { type: "reset", capacity: 9, credits: 9 } as const;
    const { controller } = setup({
      configureGroup: [
        { key: "short", config: { ...perSecond(), per: milliseconds(TTL) } },
        { key: "long", config: { ...perSecond(), per: seconds(60) } },
        {
          key: "quota",
          config: { ...perSecond(), quota: { ...quota, every: seconds(90) } },
        },
      ],
    });
    expect(controller.warnings.map((it) => it.code)).toEqual([
      "group-outlives-idle-time",
      "group-outlives-idle-time",
    ]);
    expect(controller.warnings[0]?.message).toMatch(
      /^configureGroup\[1\]\.config\.per is 60000 ms, .*idleTimeToLive.*1000 ms.*maxActiveGroups/,
    );
    expect(controller.warnings[1]?.message).toMatch(
      /^configureGroup\[2\]\.config\.quota\.every is 90000 ms/,
    );
  });
});

describe("idle groups", () => {
  // DGC-009, DGC-013, DGC-021, DGC-034
  it("evicts a group once it has been empty for its time to live", async () => {
    const { clock, configured, controller, finishAll, ofType, run } = setup();
    void run(call(1));
    await clock.advance(300);
    await finishAll();
    await clock.advance(TTL - 1);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 0,
      evictedGroups: 1,
      peakActiveGroups: 1,
      totals: { accepted: 1, succeeded: 1 },
    });
    expect(ofType("group-evicted")).toMatchObject([
      { group: "a", policy: "rate", idleForMs: TTL },
    ]);
    expect(clock.pendingTimers).toBe(0);

    void run(call(2));
    expect(configured).toEqual(["a", "a"]);
    expect(controller.snapshot().totals.started).toBe(2);
  });

  // DGC-010, DGC-011
  it("never evicts a group with running or queued work", async () => {
    const { clock, controller, finishAll, ofType, run, task } = setup();
    const first = run(call(1));
    const second = run(call(2));
    await clock.advance(20 * TTL);
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 1 });
    await finishAll();
    await clock.advance(20 * TTL);
    expect(task.started).toEqual([1, 2]);
    await finishAll();
    expect((await first).ok && (await second).ok).toBe(true);
    expect(ofType("group-evicted")).toEqual([]);
    await clock.advance(TTL);
    expect(ofType("group-evicted")).toHaveLength(1);
  });

  // DGC-010, DGC-025
  it("never evicts a group whose work waits for the limit", async () => {
    const { clock, ofType, run, task } = setup({
      configureGroup: () => ({ ...perSecond(), per: seconds(100) }),
    });
    void run(call(1));
    void run(call(2));
    task.succeed(1);
    await clock.advance(99_999);
    expect(ofType("group-evicted")).toEqual([]);
    await clock.advance(1);
    expect(task.started).toEqual([1, 2]);
  });

  it("counts a timed-out task as work until it really ends", async () => {
    const { clock, controller, finishAll, run } = setup({
      configureGroup: () => ({
        ...rate(),
        executionTimeout: milliseconds(10),
      }),
    });
    const late = run(call(1));
    await clock.advance(5 * TTL);
    expect(await late).toMatchObject({ error: { type: "timed-out" } });
    expect(controller.snapshot().activeGroups).toBe(1);
    await finishAll();
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
  });

  // DGC-012
  it("keeps a group that is used again just before its eviction", async () => {
    const { clock, configured, controller, finishAll, run, task } = setup();
    void run(call(1));
    await finishAll();
    // The eviction is due, but its timer is late.
    clock.skip(TTL + 5);
    void run(call(2));
    await clock.advance(0);
    expect(task.started).toEqual([1, 2]);
    expect(configured).toEqual(["a"]);
    await finishAll();
    await clock.advance(TTL - 1);
    expect(controller.snapshot().activeGroups).toBe(1);
  });

  it("counts from the end of work that came right after other work", async () => {
    const { clock, controller, finishAll, run, task } = setup();
    // The slot is free, but the queue has not been looked at again.
    const stop = controller.subscribe((event) => {
      if (event.type !== "slot-released") return;
      stop();
      void run(call(2));
    });
    void run(call(1));
    await finishAll();
    expect(task.started).toEqual([1, 2]);
    // Between two looks at the group, so that only its idle time decides.
    await clock.advance(4.5 * TTL);
    await finishAll();
    await clock.advance(TTL - 1);
    expect(controller.snapshot().activeGroups).toBe(1);
  });

  it("evicts a group whose only calls were refused or cancelled", async () => {
    const { clock, controller, run, task } = setup();
    const abort = new AbortController();
    abort.abort();
    await run(call(1), { signal: abort.signal });
    await run(call(2, "b"), { cost: 3 });
    expect(task.started).toEqual([]);
    expect(controller.snapshot().activeGroups).toBe(2);
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
  });

  it("uses one timer for the expiry of all groups", async () => {
    const { clock, controller, finishAll, run } = setup({
      maxActiveGroups: 500,
    });
    for (let id = 0; id < 500; id++) void run(call(id, `t${id}`));
    await finishAll();
    expect(clock.pendingTimers).toBe(1);
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  // DGC-025: eviction must not hand out a second budget
  it.each<[string, object, number]>([
    ["sliding window", {}, 10_000],
    ["fixed window", { strategy: { type: "fixed-window" } }, 10_000],
    [
      "token bucket",
      { strategy: { type: "token-bucket", capacity: 2 } },
      10_000,
    ],
    [
      "token bucket that starts half full",
      {
        strategy: { type: "token-bucket", capacity: 2, initialTokens: 1 },
      },
      5_000,
    ],
    [
      "quota",
      {
        per: seconds(1),
        quota: { type: "reset", capacity: 2, credits: 2, every: seconds(30) },
      },
      30_000,
    ],
    ["spacing", { per: seconds(1), minimumStartSpacing: seconds(20) }, 20_000],
  ])("keeps a %s until it is as good as new", async (_, rule, freeAt) => {
    const { clock, configured, controller, finishAll, run } = setup({
      configureGroup: (key) => {
        configured.push(key);
        return { ...perSecond(2), per: seconds(10), ...rule };
      },
    });
    void run(call(1));
    void run(call(2), { startDeadline: startWithin(milliseconds(1)) });
    await finishAll();
    await clock.advance(freeAt - 1);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1 + TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
  });
});

const mixed = (key: string) => (key === "t" ? perSecond(1) : rate(4));

describe("snapshot", () => {
  // DGC-019
  it("reports how much could run at the same time", () => {
    const open = setup({ configureGroup: mixed });
    void open.run(call(1, "a"));
    void open.run(call(2, "b"));
    const exposure = () => open.controller.snapshot().maxConcurrency;
    expect(exposure()).toEqual({ type: "computed", limit: 8 });
    void open.run(call(3, "t"));
    expect(exposure()).toEqual({ type: "unbounded" });

    const limited = setup({
      configureGroup: mixed,
      globalConcurrency: 3,
    });
    void limited.run(call(1, "t"));
    expect(limited.controller.snapshot().maxConcurrency).toEqual({
      type: "global-limit",
      limit: 3,
    });
  });

  // DGC-020
  it("counts groups and adds up their work", async () => {
    const { clock, controller, finishAll, run } = setup({
      configureGroup: (key) => (key === "t" ? perSecond(1) : rate()),
      maxActiveGroups: 2,
    });
    void run(call(1, "a"));
    void run(call(2, "t"));
    void run(call(3, "b"));
    void run(call(4, "a"));
    expect(controller.snapshot()).toMatchObject({
      state: "running",
      inFlight: 2,
      queued: 1,
      waitingForQueue: 0,
      activeGroups: 2,
      maxActiveGroups: 2,
      peakActiveGroups: 2,
      rateGroups: 1,
      throughputGroups: 1,
      evictedGroups: 0,
      refusedCalls: 1,
      totals: { accepted: 3, started: 2, rejected: 1 },
      synchronization: { type: "none" },
    });
    await finishAll();
    await finishAll();
    await clock.advance(5 * TTL);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 0,
      peakActiveGroups: 2,
      rateGroups: 0,
      throughputGroups: 0,
      evictedGroups: 2,
      totals: { accepted: 3, succeeded: 3, rejected: 1 },
      maxConcurrency: { type: "computed", limit: 0 },
    });
    expect(Object.isFrozen(controller.snapshot())).toBe(true);
  });
});

describe("events of the children", () => {
  it("names the group and the one controller in all of them", async () => {
    const { clock, controller, events, run } = setup({
      configureGroup: () => perSecond(1),
    });
    void run(call(1));
    void run(call(2));
    await clock.advance(1_000);
    expect(events.map((it) => it.type)).toEqual([
      "group-created",
      "job-started",
      "credits-spent",
      "job-queued",
      "eligibility-delayed",
      "job-started",
      "credits-spent",
    ]);
    for (const event of events) {
      expect(event).toMatchObject({ group: "a", controllerId: controller.id });
    }
  });
});

describe("closing", () => {
  // DGC-022, DGC-023
  it.each(["drain", "cancel-pending"] as const)(
    "closes every group with %s and waits for all of them",
    async (mode) => {
      const { clock, controller, events, run, task } = setup({
        globalConcurrency: 2,
        gracefulShutdownPeriod: milliseconds(100),
      });
      for (const id of [1, 2]) void run(call(id, "a"));
      for (const id of [3, 4]) void run(call(id, "b"));
      const closed = controller.close({ mode });
      let isClosed = false;
      void closed.then(() => (isClosed = true));
      expect(await run(call(5, "a"))).toMatchObject({
        error: { type: "controller-closed" },
      });
      expect(await run(call(6, "new"))).toMatchObject({
        error: { type: "controller-closed" },
      });
      expect(controller.canStartNow({ group: "new" })).toBe(false);
      task.succeed(1);
      await settle();
      expect(isClosed).toBe(false);
      for (let turn = 0; turn < 3; turn++) {
        task.succeedAll();
        await settle();
      }
      await closed.orThrow();
      expect([...task.started].sort((a, b) => a - b)).toEqual(
        mode === "drain" ? [1, 2, 3, 4] : [1, 3],
      );
      expect(controller.snapshot()).toMatchObject({
        state: "closed",
        activeGroups: 0,
        evictedGroups: 0,
        inFlight: 0,
      });
      expect(clock.pendingTimers).toBe(0);
      const states = events.flatMap((it) =>
        it.type === "controller-state-changed" ? [it.to] : [],
      );
      expect(states).toEqual([
        mode === "drain" ? "draining" : "cancelling",
        "closed",
      ]);
    },
  );

  it("closes at once when no group is in use", async () => {
    const { clock, controller, finishAll, run } = setup();
    void run(call(1));
    await finishAll();
    const closed = controller.close();
    expect(controller.snapshot().state).toBe("closed");
    await closed.orThrow();
    expect(clock.pendingTimers).toBe(0);
  });

  it("stops a drain that takes longer than the shutdown period", async () => {
    const { clock, controller, run, task } = setup({
      gracefulShutdownPeriod: milliseconds(50),
    });
    const calls = [run(call(1)), run(call(2)), run(call(3, "b"))];
    const closed = controller.close();
    await clock.advance(49);
    expect(controller.snapshot().state).toBe("draining");
    await clock.advance(1);
    expect(controller.snapshot().state).toBe("cancelling");
    expect(await Promise.all(calls)).toMatchObject([
      { error: { stage: "executing", reason: "shutdown" } },
      { error: { stage: "queued", reason: "shutdown" } },
      { error: { stage: "executing", reason: "shutdown" } },
    ]);
    task.succeedAll();
    await closed.orThrow();
  });

  it("settles map items that were not submitted yet", async () => {
    const { controller, run, task } = setup();
    const results = run.map(Array.from({ length: 30 }, (_, id) => call(id)));
    const closed = controller.close({ mode: "cancel-pending" });
    task.succeedAll();
    await closed.orThrow();
    const outcomes = await Promise.all(results);
    expect(
      outcomes.filter((it) => !it.ok && it.error.type === "cancelled").length,
    ).toBe(30);
  });

  it("stops waiting when its signal aborts, and can be repeated", async () => {
    const { controller, run, task } = setup();
    void run(call(1));
    const abort = new AbortController();
    const waiting = controller.close({ signal: abort.signal });
    abort.abort();
    expect(await waiting).toMatchObject({ error: { type: "close-cancelled" } });
    expect(() => controller.close({ mode: "now" as never })).toThrow(/mode/);
    task.succeed(1);
    await controller.close().orThrow();
  });

  it("may be closed by a listener or a resolver", async () => {
    const first = setup();
    first.controller.subscribe((event) => {
      if (event.type === "group-created") void first.controller.close();
    });
    expect(await first.run(call(1))).toMatchObject({
      error: { type: "controller-closed" },
    });

    const second = setup({
      configureGroup: () => {
        void second.controller.close();
        return rate();
      },
    });
    expect(await second.run(call(1))).toMatchObject({
      error: { type: "controller-closed" },
    });
    await second.controller.close().orThrow();
    expect(second.controller.snapshot().activeGroups).toBe(0);
  });
});

describe("child options and queries", () => {
  // DGC-032
  it("lets a group use its own clock, without changing its time to live", async () => {
    const own = new VirtualClock(0);
    const { clock, controller, finishAll, run, task } = setup({
      configureGroup: () => ({ ...perSecond(1), clock: own }),
    });
    void run(call(1));
    void run(call(2));
    await clock.advance(5_000);
    expect(task.started).toEqual([1]);
    await own.advance(1_000);
    expect(task.started).toEqual([1, 2]);
    await finishAll();
    await own.advance(1_000);
    await clock.advance(2 * TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
  });

  // DGC-032: every queue option works for both kinds
  it.each([
    ["rate", rate()],
    ["throughput", { ...perSecond(1), per: seconds(60) }],
  ] as const)("applies queue options to a %s group", async (_, config) => {
    const { clock, run, task } = setup({
      configureGroup: () => ({
        ...config,
        maxQueued: 1,
        overflow: { type: "wait", maxWaiting: 1 },
        queueWaitTimeout: milliseconds(10),
        executionTimeout: milliseconds(20),
      }),
    });
    const calls = [1, 2, 3, 4].map((id) => run(call(id)));
    expect(await calls[3]).toMatchObject({
      error: { type: "waiting-room-full" },
    });
    await clock.advance(20);
    expect(await Promise.all(calls.slice(0, 3))).toMatchObject([
      { error: { stage: "execution" } },
      { error: { stage: "queue-wait" } },
      { error: { stage: "queue-wait" } },
    ]);
    expect(task.started).toEqual([1]);
  });

  it("accepts a cost only for throughput groups", async () => {
    const { run, task } = setup({
      configureGroup: (key) => (key === "t" ? perSecond(3) : rate()),
    });
    void run(call(1, "t"), { cost: 2 });
    void run(call(2, "t"), { cost: 2 });
    expect(task.started).toEqual([1]);
    expect(await run(call(3, "a"), { cost: 2 })).toMatchObject({
      error: { type: "invalid-call-options" },
    });
  });

  it("answers for one group and creates none", () => {
    const { configured, controller, run } = setup({
      configureGroup: (key) => {
        configured.push(key);
        return key === "t" ? perSecond(1) : rate();
      },
      maxActiveGroups: 2,
    });
    expect(controller.canStartNow({ group: "a" })).toBe(true);
    expect(controller.estimateStart({ group: "a" })).toEqual({ type: "now" });
    expect(configured).toEqual([]);
    void run(call(1, "a"));
    void run(call(2, "t"));
    expect(controller.canStartNow({ group: "a" })).toBe(false);
    expect(controller.estimateStart({ group: "a" }).type).toBe("unknown");
    expect(controller.estimateStart({ group: "t" })).toEqual({
      type: "at",
      startsIn: 1_000,
      basis: "computed",
    });
    expect(controller.canStartNow({ group: "new" })).toBe(false);
    expect(controller.estimateStart({ group: "new" }).type).toBe("unknown");
    expect(controller.canStartNow({ group: 5 as never })).toBe(false);
    const ask = controller as unknown as {
      canStartNow: () => boolean;
      estimateStart: () => unknown;
    };
    expect(ask.canStartNow()).toBe(false);
    expect(ask.estimateStart()).toEqual({ type: "unknown" });
  });

  // DGC-016
  it("counts the place of an expired group as free, as a call does", async () => {
    const { clock, controller, finishAll, run, task } = setup({
      maxActiveGroups: 1,
    });
    void run(call(1));
    await finishAll();
    clock.skip(TTL - 1);
    expect(controller.canStartNow({ group: "b" })).toBe(false);
    // The timer that would evict "a" is late.
    clock.skip(1);
    expect(controller.canStartNow({ group: "b" })).toBe(true);
    expect(controller.estimateStart({ group: "b" })).toEqual({ type: "now" });
    void run(call(2, "b"));
    expect(task.started).toEqual([1, 2]);
  });

  it("keeps shared jobs of different groups apart", async () => {
    const { controller, task } = setup();
    const run = controller.wrap(task.run, { shareJobBy: () => "same" });
    const calls = [run(call(1)), run(call(2, "b")), run(call(3, "b"))];
    expect(task.started).toEqual([1, 2]);
    task.succeedAll();
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
  });
});
