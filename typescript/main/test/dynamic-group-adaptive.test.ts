import { describe, expect, it } from "vitest";
import {
  type AdaptiveCapacityPolicy,
  type Clock,
  createAdaptivePolicy,
  createDefaultOverclockPolicy,
  type Duration,
  type DynamicGroupConfiguration,
  minutes,
  seconds,
} from "../src/index.js";
import { KEEP, manualPolicy, NOMINAL, set } from "./support/adaptive.js";
import {
  call,
  type Options,
  perSecond,
  rate,
  setup,
  TTL,
} from "./support/dynamic-groups.js";
import { settle } from "./support/virtual-clock.js";

const adapted = (
  adaptive: AdaptiveCapacityPolicy,
  config: DynamicGroupConfiguration = rate(4),
): DynamicGroupConfiguration => ({ ...config, adaptive });

/** Group "a" follows a policy that the test controls. The others follow none. */
function setupAdaptive(
  config: DynamicGroupConfiguration = rate(4),
  options: Partial<Options> = {},
  settings: Parameters<typeof manualPolicy>[0] = {},
) {
  const manual = manualPolicy({ enterAfter: seconds(1), ...settings });
  const base = setup({
    configureGroup: (key) =>
      key === "a" ? adapted(manual.policy, config) : config,
    ...options,
  });
  let nextId = 0;
  return {
    ...base,
    manual,
    load: (count: number, tenant = "a") => {
      for (let turn = 0; turn < count; turn++) {
        void base.run(call(nextId++, tenant));
      }
    },
  };
}

describe("a group with an adaptive policy", () => {
  // DGC-032, AC-001, AC-012, AC-018
  it("moves the limit of that group alone, never above it", async () => {
    const { clock, controller, load, manual, ofType, task } = setupAdaptive();
    load(6);
    load(6, "b");
    expect(task.running).toBe(8);
    manual.propose = () => set(2);
    await clock.advance(1_000);
    expect(ofType("capacity-changed")).toMatchObject([
      {
        group: "a",
        controllerId: controller.id,
        previousCapacity: 4,
        effectiveCapacity: 2,
      },
    ]);
    for (const id of [0, 1, 2]) task.succeed(id);
    await settle();
    const running = () => controller.snapshot().inFlight;
    // Two of "a" run, which is its limit now, and four of "b".
    expect(running()).toBe(6);
    manual.propose = () => set(99);
    await clock.advance(3_000);
    expect(ofType("capacity-changed").at(-1)).toMatchObject({
      effectiveCapacity: 4,
    });
    expect(controller.snapshot().maxConcurrency).toEqual({
      type: "computed",
      limit: 8,
    });
  });

  // DGC-032
  it("moves the limit of a throughput group", async () => {
    const { clock, load, manual, ofType, task } = setupAdaptive(perSecond(4));
    manual.propose = () => set(2);
    load(20);
    expect(task.started).toHaveLength(4);
    await clock.advance(1_000);
    expect(ofType("capacity-changed")).toMatchObject([
      { group: "a", effectiveCapacity: 2 },
    ]);
    const before = task.started.length;
    await clock.advance(4_000);
    expect(task.started.length - before).toBeLessThanOrEqual(10);
    expect(task.started.length - before).toBeGreaterThanOrEqual(6);
  });

  it("does not take the global limit for its own", async () => {
    const { clock, load, manual } = setupAdaptive(rate(4), {
      globalConcurrency: 2,
    });
    load(6);
    await clock.advance(1_000);
    expect(manual.samples).toMatchObject([
      { used: 2, queued: 4, isSaturated: false },
    ]);
  });

  it("works under a global limit", async () => {
    const { clock, finishAll, load, manual, task } = setupAdaptive(rate(4), {
      globalConcurrency: 3,
    });
    manual.propose = () => set(1);
    load(8);
    await settle();
    expect(task.running).toBe(3);
    await clock.advance(1_000);
    await finishAll();
    expect(task.running).toBe(1);
    load(2, "b");
    await settle();
    expect(task.running).toBe(3);
  });

  // AC-023
  it("survives a policy that calls back into the controller", async () => {
    const { clock, controller, load, manual } = setupAdaptive();
    manual.propose = () => {
      void controller.snapshot();
      load(1, "b");
      void controller.close();
      return set(1);
    };
    load(1);
    await clock.advance(1_000);
    expect(controller.snapshot().state).toBe("draining");
  });
});

describe("the policy of a group is checked", () => {
  const broken = { adaptive: {} } as never;
  const throwing = createAdaptivePolicy({
    initialState: {},
    decide: () => ({ state: {}, proposal: KEEP }),
    check: () => {
      throw new Error("boom");
    },
  });

  it("when the group is created, or at once for a table", async () => {
    const { controller, run } = setup({
      configureGroup: (key) =>
        key === "a" ? { ...rate(), ...(broken as object) } : adapted(throwing),
    });
    for (const [key, message] of [
      ["a", /adaptive must be a function/],
      ["b", /boom/],
    ] as const) {
      const result = await run(call(1, key));
      expect(result).toMatchObject({
        error: { type: "group-resolution-failed" },
      });
      expect(
        JSON.stringify(result, (_, it: unknown) =>
          it instanceof Error ? it.message : it,
        ),
      ).toMatch(message);
    }
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(() =>
      setup({
        configureGroup: [
          { key: "a", config: { ...rate(), ...(broken as object) } },
        ],
      }),
    ).toThrow("configureGroup[0].config.adaptive must be a function");
  });

  // D-266
  it("announces its warnings once per code", () => {
    const codes: string[] = [];
    const adaptive = createDefaultOverclockPolicy({ nominal: 9 });
    const { controller, run } = setup({
      configureGroup: () => adapted(adaptive),
      onWarning: ({ code }) => codes.push(code),
    });
    expect(controller.warnings).toEqual([]);
    for (const id of [1, 2, 3]) void run(call(id, `t${id}`));
    expect(codes).toEqual(["no-room-to-overclock"]);

    const known = setup({
      configureGroup: [{ key: "a", config: adapted(adaptive) }],
    });
    expect(known.controller.warnings).toMatchObject([
      {
        code: "no-room-to-overclock",
        message: expect.stringMatching(
          /^configureGroup\[0\]\.config\.adaptive: The policy's nominal is 9/,
        ) as string,
      },
    ]);
  });
});

// D-266
it("checks the policy of a group against its period", () => {
  const adaptive = createDefaultOverclockPolicy({ nominal: 1 });
  const codesPer = (per: Duration) =>
    setup({
      // As long as the longest period, or that gives a warning of its own.
      idleTimeToLive: minutes(1),
      configureGroup: [
        {
          key: "a",
          config: {
            limit: 4,
            per,
            strategy: { type: "sliding-window" },
            maxQueued: 10,
            adaptive,
          },
        },
      ],
    }).controller.warnings.map((it) => it.code);
  expect(codesPer(seconds(1))).toEqual([]);
  expect(codesPer(minutes(1))).toEqual(["overclock-too-short"]);
});

describe("eviction of a group with an adaptive policy", () => {
  // DGC-009: a new child would start at its normal capacity
  it("waits until a lowered limit is back to normal", async () => {
    const { clock, controller, finishAll, load, manual, ofType } =
      setupAdaptive();
    manual.propose = () => set(1);
    load(1);
    await clock.advance(1_000);
    await finishAll();
    await clock.advance(20 * TTL);
    expect(controller.snapshot().activeGroups).toBe(1);
    manual.propose = () => NOMINAL;
    await clock.advance(1_001);
    expect(ofType("group-evicted")).toMatchObject([{ group: "a" }]);
    expect(clock.pendingTimers).toBe(0);
  });

  // AC-014: a new child could overclock again at once
  it("waits until the cooldown after an overclock is over", async () => {
    const { clock, controller, finishAll, load, manual } = setupAdaptive(
      rate(4),
      {},
      { nominal: 2, cooldown: seconds(30) },
    );
    manual.propose = () => set(4);
    load(1);
    await clock.advance(2_000);
    manual.propose = () => NOMINAL;
    await clock.advance(1_000);
    await finishAll();
    await clock.advance(29_999);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1);
    expect(controller.snapshot().activeGroups).toBe(0);
  });

  it("is not late for a group that never adapted", async () => {
    const { clock, controller, finishAll, load } = setupAdaptive();
    load(1);
    await finishAll();
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not evict a lowered group whose sample is late", async () => {
    const { clock, controller, finishAll, load, manual, run } = setupAdaptive(
      rate(4),
      { maxActiveGroups: 1 },
    );
    manual.propose = () => set(1);
    load(1);
    await clock.advance(1_000);
    await finishAll();
    clock.skip(5 * TTL);
    expect(await run(call(9, "b"))).toMatchObject({
      error: { type: "group-capacity-reached" },
    });
    expect(controller.snapshot().activeGroups).toBe(1);
  });
});

/** Samples far less often than idle groups are removed. */
const slowPolicy = () =>
  setupAdaptive(
    rate(4),
    {},
    {
      every: seconds(10),
      classify: ({ ok }) => ({ type: ok ? "success" : "throttled" }),
    },
  );

describe("outcomes that the policy has not seen yet", () => {
  // DGC-009, AC-012: a burst shorter than a sample would never be answered
  it("keep the group of a throttled call until the next sample", async () => {
    const { clock, controller, finishAll, load, manual, task } = slowPolicy();
    manual.propose = ({ outcome }) =>
      outcome.type === "throttled" ? set(1) : NOMINAL;
    load(1);
    await settle();
    task.fail(0, new Error("429"));
    await clock.advance(9_999);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1);
    expect(manual.samples).toMatchObject([{ outcomes: { throttled: 1 } }]);

    load(4);
    await settle();
    expect(controller.snapshot()).toMatchObject({ inFlight: 1, queued: 3 });
    for (let turn = 0; turn < 4; turn++) await finishAll();
    await clock.advance(20_000);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("go once the sample has been answered with the normal limit", async () => {
    const { clock, controller, load, manual, task } = slowPolicy();
    load(1);
    await settle();
    task.fail(0, new Error("429"));
    await clock.advance(10_000 + TTL);
    expect(manual.samples).toHaveLength(1);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("do not keep the group if nothing was throttled", async () => {
    const { clock, controller, finishAll, load } = slowPolicy();
    load(1);
    await finishAll();
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
  });
});

/** Knows which pending timers would keep a process running. */
const recordingClock = (clock: Clock) => {
  const foreground = new Set<object>();
  const recording: Clock = {
    now: () => clock.now(),
    setTimer: (callback, delay, options) => {
      const key = {};
      const timer = clock.setTimer(() => {
        foreground.delete(key);
        callback();
      }, delay);
      if (options?.background !== true) foreground.add(key);
      return {
        cancel: () => {
          foreground.delete(key);
          timer.cancel();
        },
      };
    },
  };
  return { foreground, recording };
};

describe("timers of adaptive groups", () => {
  it("do not keep a process running, and are shared", async () => {
    const source = setup();
    const { foreground, recording } = recordingClock(source.clock);
    const { policy } = manualPolicy({}, set(1));
    const { controller, run, task } = setup({
      configureGroup: () => adapted(policy),
      clock: recording,
      maxActiveGroups: 50,
    });
    for (let id = 0; id < 50; id++) void run(call(id, `t${id}`));
    await source.clock.advance(1_000);
    task.succeedAll();
    await source.clock.advance(5_000);
    expect(controller.snapshot().activeGroups).toBe(50);
    expect(foreground.size).toBe(0);
    // One for all samples, and one for all expiries.
    expect(source.clock.pendingTimers).toBe(2);
    await controller.close().orThrow();
    expect(source.clock.pendingTimers).toBe(0);
  });
});
