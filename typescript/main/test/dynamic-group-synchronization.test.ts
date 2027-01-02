import { describe, expect, it } from "vitest";
import {
  createDefaultOverclockPolicy,
  createInMemorySynchronization,
  type DynamicGroupConfiguration,
  type DynamicGroupEvent,
  milliseconds,
  seconds,
  type SynchronizationCapability,
  type SynchronizationScope,
} from "../src/index.js";
import {
  call,
  type Options,
  perSecond,
  rate,
  setup,
  TTL,
} from "./support/dynamic-groups.js";
import {
  ALL_CAPABILITIES,
  answerOf,
  ScriptedScope,
} from "./support/scripted-scope.js";
import { settle } from "./support/virtual-clock.js";

const shared = (
  synchronization: SynchronizationScope,
  config: DynamicGroupConfiguration = rate(),
): DynamicGroupConfiguration => ({ ...config, synchronization });

/** Groups with a scripted scope each, except for keys that start with "local". */
function setupShared(
  config: (key: string) => DynamicGroupConfiguration = () => rate(),
  options: Partial<Options> = {},
) {
  const scopes = new Map<string, ScriptedScope>();
  const base = setup({
    configureGroup: (key) =>
      key.startsWith("local") ? config(key) : shared(scopeOf(key), config(key)),
    ...options,
  });
  const provider = createInMemorySynchronization({ clock: base.clock });
  const scopeOf = (key: string): ScriptedScope => {
    let scope = scopes.get(key);
    if (scope === undefined) {
      scope = new ScriptedScope(provider.scope(key));
      scopes.set(key, scope);
    }
    return scope;
  };
  return { ...base, provider, scopeOf };
}

/** The message behind a call that failed because its group could not be created. */
const causeOf = async (
  result: ReturnType<ReturnType<typeof setup>["run"]>,
): Promise<string> => {
  const { error } = (await result) as { error?: { cause?: unknown } };
  return error?.cause instanceof Error ? error.cause.message : "no cause";
};

const WAIT = answerOf({
  type: "denied",
  retry: { type: "when-signalled" },
});

const without = (missing: SynchronizationCapability) => {
  const scope = new ScriptedScope();
  scope.capabilities = new Set(ALL_CAPABILITIES.filter((it) => it !== missing));
  return scope;
};

describe("configuring a scope for a group", () => {
  // SP-003, SP-013
  it.each([
    ["rate", "atomic-concurrency-claim", rate()],
    ["rate", "leases", rate()],
    ["rate", "membership", rate()],
    ["throughput", "atomic-throughput-reservation", perSecond()],
    ["throughput", "authoritative-time", perSecond()],
    ["throughput", "configuration-epoch", perSecond()],
  ] as const)(
    "refuses a %s group whose scope lacks %s",
    async (_, missing, config) => {
      const scope = without(missing);
      const message = `DynamicGroupController cannot use the accurate synchronization scope "scripted", because it does not declare: ${missing}.`;
      const { controller, run, task } = setup({
        configureGroup: () => shared(scope, config),
      });
      const result = run(call(1));
      expect(await result).toMatchObject({
        error: { type: "group-resolution-failed" },
      });
      expect(await causeOf(result)).toContain(message);
      expect(task.started).toEqual([]);
      expect(controller.snapshot().activeGroups).toBe(0);
      expect(scope.listeners).toBe(0);

      expect(() =>
        setup({
          configureGroup: [
            { key: "a", config: rate() },
            { key: "b", config: shared(scope, config) },
          ],
        }),
      ).toThrow(`configureGroup[1].config.synchronization: ${message}`);
    },
  );

  // SP-003: what the other kind of group needs does not matter
  it("asks only for what the policy of the group needs", async () => {
    const { run, task } = setup({
      configureGroup: (key) =>
        key === "r"
          ? shared(without("authoritative-time"), rate())
          : shared(without("leases"), perSecond()),
    });
    void run(call(1, "r"));
    void run(call(2, "t"));
    await settle();
    expect(task.started).toEqual([1, 2]);
  });

  it.each([rate(), perSecond()])(
    "refuses a scope together with adaptive",
    async (config) => {
      const both = {
        ...config,
        synchronization: new ScriptedScope(),
        adaptive: createDefaultOverclockPolicy({ nominal: 1 }),
      };
      const { run } = setup({ configureGroup: () => both });
      expect(await causeOf(run(call(1)))).toContain(
        "adaptive cannot be combined with synchronization",
      );
      expect(() =>
        setup({ configureGroup: [{ key: "a", config: both }] }),
      ).toThrow(
        "configureGroup[0].config.adaptive cannot be combined with synchronization",
      );
    },
  );

  it("reports a scope that throws while the group is created", async () => {
    const scope = new ScriptedScope();
    const { onChange } = scope;
    scope.onChange = () => {
      throw new Error("boom");
    };
    const { controller, ofType, run, task } = setup({
      configureGroup: () => shared(scope),
      globalConcurrency: 1,
    });
    expect(await causeOf(run(call(1)))).toContain("boom");
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(ofType("group-created")).toEqual([]);
    scope.onChange = onChange;
    void run(call(2));
    await settle();
    expect(task.started).toEqual([2]);
  });

  // DGC-003, DGC-017
  it("keeps its bounds if a scope makes calls while it is connected", async () => {
    const outer = new ScriptedScope();
    const inner = new ScriptedScope();
    const { onChange } = outer;
    const nested: Promise<unknown>[] = [];
    outer.onChange = (listener) => {
      nested.push(run(call(2, "a")), run(call(3, "b")));
      return onChange(listener);
    };
    const { controller, ofType, run, task } = setup({
      configureGroup: (key) => shared(key === "a" ? outer : inner),
      maxActiveGroups: 1,
    });
    const first = run(call(1, "a"));
    expect(await nested[0]).toMatchObject({
      error: { type: "group-resolution-failed" },
    });
    expect(await first).toMatchObject({
      error: { type: "group-capacity-reached" },
    });
    await settle();
    expect(task.started).toEqual([3]);
    expect(ofType("group-created")).toMatchObject([{ group: "b" }]);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 1,
      peakActiveGroups: 1,
    });
    // The group that was not needed has let go of its scope.
    expect(outer.listeners).toBe(0);
  });
});

describe("a group with a scope", () => {
  // DGC-032, SP-001, SP-002, SP-016, SP-027
  it("asks before every start, and only for its own group", async () => {
    const { controller, run, scopeOf, task } = setupShared((key) =>
      key === "t" ? perSecond(3) : rate(2),
    );
    void run(call(1, "r"), { id: "one" });
    void run(call(2, "t"), { id: "two", cost: 2 });
    void run(call(3, "local"));
    expect(task.started).toEqual([3]);
    await settle();
    expect(task.started).toEqual([3, 1, 2]);
    expect(scopeOf("r").claims).toEqual([
      {
        type: "concurrency",
        identity: {
          controllerId: `${controller.id}/1`,
          jobId: "one",
          reservation: 1,
        },
        limit: 2,
      },
    ]);
    expect(scopeOf("t").claims).toMatchObject([
      {
        type: "throughput",
        identity: { jobId: "two" },
        cost: 2,
        rule: { limit: 3, per: 1_000, strategy: { type: "sliding-window" } },
        epoch: 1,
      },
    ]);
  });

  // SP-009, SP-029
  it("shares the limit of a tenant, and only of that tenant", async () => {
    const provider = createInMemorySynchronization();
    const configureGroup = (key: string) => shared(provider.scope(key));
    const first = setup({ configureGroup });
    const second = setup({ configureGroup });
    void first.run(call(1, "a"));
    await settle();
    void second.run(call(2, "a"));
    void second.run(call(3, "b"));
    await settle();
    expect(second.task.started).toEqual([3]);
    first.task.succeed(1);
    await settle();
    expect(second.task.started).toEqual([3, 2]);
  });

  // SP-006: a repeated identity would be granted without taking anything
  it("never uses an identity twice, whatever group asks", async () => {
    const scope = new ScriptedScope();
    const { clock, finishAll, run, task } = setup({
      configureGroup: () => shared(scope),
    });
    void run(call(1, "a"));
    void run(call(2, "b"));
    await settle();
    expect(task.started).toEqual([1]);
    await finishAll();
    await finishAll();
    expect(task.started).toEqual([1, 2]);
    await clock.advance(2 * TTL);
    void run(call(3, "a"));
    await settle();
    expect(task.started).toEqual([1, 2, 3]);
    const used = scope.claims.map(
      ({ identity }) => `${identity.controllerId} ${identity.reservation}`,
    );
    expect(new Set(used).size).toBe(used.length);
    // Two groups for "a" and one for "b".
    const claimants = scope.claims.map((it) => it.identity.controllerId);
    expect(new Set(claimants).size).toBe(3);
  });

  // SP-015
  it("applies the stricter rule of two groups that share a scope", async () => {
    const base = setup({
      configureGroup: (key) =>
        shared(provider.scope("one"), perSecond(key === "strict" ? 1 : 5)),
    });
    const { clock, controller, finishAll, run, task } = base;
    const provider = createInMemorySynchronization({ clock });
    void run(call(1, "strict"));
    await settle();
    for (let id = 2; id < 12; id++) void run(call(id, "loose"));
    await clock.advance(1_000);
    expect(task.started).toEqual([1, 2]);

    // Once the strict group is gone, its rule is too.
    await finishAll();
    for (let second = 0; second < 30; second++) {
      await clock.advance(1_000);
      await finishAll();
    }
    void run(call(20, "loose"));
    await clock.advance(1_000);
    const before = task.started.length;
    for (let id = 21; id < 31; id++) void run(call(id, "loose"));
    await clock.advance(999);
    expect(controller.snapshot().activeGroups).toBe(1);
    expect(task.started.length - before).toBe(5);
  });

  it("does not claim to know when a call would start", async () => {
    const { controller, run } = setupShared(() => rate(2));
    void run(call(1));
    await settle();
    expect(controller.canStartNow({ group: "a" })).toBe(true);
    expect(controller.estimateStart({ group: "a" })).toEqual({
      type: "unknown",
    });
  });

  it("lets only the scope pace starts", async () => {
    const { clock, run, task } = setupShared(() => ({
      ...perSecond(10),
      minimumStartSpacing: milliseconds(100),
    }));
    for (let id = 0; id < 5; id++) void run(call(id));
    await clock.advance(400);
    expect(task.started).toHaveLength(5);
  });
});

const evictions = (
  ofType: (type: "group-evicted") => readonly DynamicGroupEvent[],
) => ofType("group-evicted").length;

describe("eviction of a group with a scope", () => {
  // DGC-011: the caller has left, but the scope still decides
  it("waits for a claim that is being decided", async () => {
    const { clock, controller, ofType, run, scopeOf, task } = setupShared();
    const scope = scopeOf("a");
    scope.isPaused = true;
    const abort = new AbortController();
    const result = run(call(1), { signal: abort.signal });
    await settle();
    abort.abort();
    expect(await result).toMatchObject({ error: { type: "cancelled" } });
    expect(controller.snapshot()).toMatchObject({ queued: 0, inFlight: 0 });
    await clock.advance(5 * TTL);
    expect(evictions(ofType)).toBe(0);

    scope.isPaused = false;
    scope.answer();
    await settle();
    expect(scope.held).toBe(0);
    expect(task.started).toEqual([]);
    await clock.advance(TTL - 1);
    expect(evictions(ofType)).toBe(0);
    await clock.advance(1);
    expect(evictions(ofType)).toBe(1);
    expect(scope.listeners).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("counts a denial that nobody waited for as the end of work", async () => {
    const { clock, ofType, run, scopeOf } = setupShared();
    let deny!: () => void;
    scopeOf("a").onClaim = () =>
      new Promise<void>((resolve) => (deny = resolve)).then(() => WAIT);
    const abort = new AbortController();
    void run(call(1), { signal: abort.signal });
    await settle();
    abort.abort();
    await clock.advance(5 * TTL + 300);
    deny();
    await clock.advance(TTL - 1);
    expect(evictions(ofType)).toBe(0);
    await clock.advance(1);
    expect(ofType("group-evicted")).toMatchObject([{ idleForMs: TTL }]);
  });

  it("waits until a release that failed has been repeated", async () => {
    const { clock, controller, finishAll, ofType, run, scopeOf } =
      setupShared();
    const scope = scopeOf("a");
    void run(call(1));
    await settle();
    scope.onRelease = () => Promise.reject(new Error("down"));
    await finishAll();
    await clock.advance(30 * TTL);
    expect(evictions(ofType)).toBe(0);
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "degraded",
    });
    scope.onRelease = undefined;
    await clock.advance(30_000);
    expect(evictions(ofType)).toBe(1);
    expect(scope.held).toBe(0);
  });

  // SP-015, DGC-011
  it("gives up its rule, and its successor gets no new budget", async () => {
    const { clock, controller, finishAll, run, scopeOf, task } = setupShared(
      () => ({ ...perSecond(2), per: seconds(10) }),
    );
    const scope = scopeOf("a");
    void run(call(1));
    await finishAll();
    // Another process spends the rest while this one has nothing to do.
    await clock.advance(9_999);
    const rule = { ...perSecond(2), per: seconds(10) };
    const request = {
      type: "throughput",
      identity: { controllerId: "other", jobId: "x", reservation: 1 },
      cost: 1,
      rule,
      epoch: 1,
    } as const;
    await scope.claim(request, { signal: new AbortController().signal });
    await clock.advance(1);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(scope.forgotten).toEqual([`${controller.id}/1`]);

    for (const id of [2, 3]) void run(call(id));
    await settle();
    expect(task.started).toEqual([1, 2]);
    await clock.advance(9_999);
    expect(task.started).toEqual([1, 2, 3]);
  });

  it("waits until every claim is released", async () => {
    const { clock, controller, finishAll, ofType, run, scopeOf } =
      setupShared();
    const scope = scopeOf("a");
    let released!: () => void;
    scope.onRelease = () =>
      new Promise((resolve) => {
        released = () => resolve({ ok: true, value: undefined });
      });
    void run(call(1));
    await finishAll();
    await clock.advance(5 * TTL);
    expect(controller.snapshot().inFlight).toBe(0);
    expect(evictions(ofType)).toBe(0);
    released();
    await clock.advance(TTL);
    expect(evictions(ofType)).toBe(1);
  });

  // DGC-013: thousands of groups may go at once, and a scope is user code
  it("asks no scope about its state to remove or close groups", async () => {
    const { clock, controller, finishAll, ofType, run, scopeOf } =
      setupShared();
    let asked = 0;
    const watch = (key: string): void => {
      const scope = scopeOf(key);
      const { snapshot } = scope;
      scope.snapshot = () => {
        asked++;
        return snapshot();
      };
    };
    for (const key of ["a", "b"]) {
      watch(key);
      void run(call(1, key));
      await finishAll();
      expect(asked).toBeGreaterThan(0);
      asked = 0;
      if (key === "a") await clock.advance(TTL);
    }
    expect(evictions(ofType)).toBe(1);
    await controller.close().orThrow();
    expect(asked).toBe(0);
  });

  // SP-019: a new child would start with a whole local share
  it("waits until the local share is as good as new", async () => {
    const { clock, controller, finishAll, run, scopeOf, task } = setupShared(
      () => perSecond(2),
    );
    const scope = scopeOf("a");
    scope.instances = 8;
    scope.onClaim = () => {
      throw new Error("down");
    };
    // A share of 2 credits per second among 8 is one credit in 4 seconds.
    void run(call(1));
    await finishAll();
    await clock.advance(3_999);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1);
    expect(controller.snapshot().activeGroups).toBe(0);
    void run(call(2));
    await settle();
    expect(task.started).toEqual([1, 2]);
  });

  it("keeps the spacing of starts if the scope is lost afterwards", async () => {
    const { clock, controller, finishAll, run } = setupShared(() => ({
      ...perSecond(2),
      minimumStartSpacing: seconds(20),
    }));
    void run(call(1));
    await finishAll();
    await clock.advance(19_999);
    expect(controller.snapshot().activeGroups).toBe(1);
    await clock.advance(1);
    expect(controller.snapshot().activeGroups).toBe(0);
  });
});

const down = () => Promise.reject(new Error("down"));
const startAll = async (
  { run }: Pick<ReturnType<typeof setupShared>, "run">,
  tenant: string,
) => {
  for (let id = 0; id < 8; id++) void run(call(id, tenant));
  await settle();
};

describe("a group that comes back during an outage", () => {
  // SP-018, D-199
  it.each([undefined, Number.NaN, 0])(
    "takes the share of the last known instances, not of %s",
    async (unknown) => {
      const base = setupShared(() => rate(8));
      const { clock, controller, finishAll, ofType, run, scopeOf, task } = base;
      const scope = scopeOf("a");
      scope.instances = 4;
      void run(call(1));
      await finishAll();
      scope.instances = unknown;
      scope.onClaim = down;
      await clock.advance(TTL);
      expect(evictions(ofType)).toBe(1);
      for (let round = 1; round <= 2; round++) {
        await startAll(base, "a");
        expect(task.running).toBe(2);
        expect(controller.snapshot().synchronization).toMatchObject({
          instances: 4,
        });
        for (let turn = 0; turn < 4; turn++) await finishAll();
        // The second time, only the first group had heard the count.
        await clock.advance(TTL);
        expect(evictions(ofType)).toBe(round + 1);
      }
    },
  );

  it("believes the scope again as soon as that knows better", async () => {
    const base = setupShared(() => rate(8));
    const { clock, finishAll, run, scopeOf, task } = base;
    const scope = scopeOf("a");
    scope.instances = 4;
    void run(call(1));
    await finishAll();
    await clock.advance(TTL);
    scope.instances = 2;
    scope.onClaim = down;
    await startAll(base, "a");
    expect(task.running).toBe(4);
  });

  it("remembers as many groups as may exist", async () => {
    const base = setupShared(() => rate(8), { maxActiveGroups: 2 });
    const { clock, finishAll, run, scopeOf, task } = base;
    // "b" was used again after "a", so "a" is the one that is forgotten.
    for (const tenant of ["b", "a", "b", "c"]) {
      const scope = scopeOf(tenant);
      scope.instances = 4;
      void run(call(1, tenant));
      await finishAll();
      await clock.advance(TTL);
    }
    for (const [tenant, share] of [
      ["b", 2],
      ["a", 8],
    ] as const) {
      const scope = scopeOf(tenant);
      scope.instances = undefined;
      scope.onClaim = down;
      await startAll(base, tenant);
      expect(task.running, tenant).toBe(share);
      for (let turn = 0; turn < 4; turn++) await finishAll();
      await clock.advance(TTL);
    }
  });
});

describe("a global limit over groups with a scope", () => {
  // DGC-018, SP-027
  it("gives the slot of a denied claim to another group", async () => {
    const { finishAll, run, scopeOf, task } = setupShared(() => rate(5), {
      globalConcurrency: 1,
    });
    const scope = scopeOf("a");
    scope.onClaim = () => WAIT;
    void run(call(1, "a"));
    await settle();
    void run(call(2, "local"));
    await settle();
    expect(task.started).toEqual([2]);

    // The denied job is the oldest one, but it waits for its slot like any other.
    void run(call(3, "local"));
    scope.onClaim = undefined;
    scope.signal();
    await settle();
    expect(task.started).toEqual([2]);
    await finishAll();
    expect(task.started).toEqual([2, 1]);
    await finishAll();
    expect(task.started).toEqual([2, 1, 3]);
    expect(task.peak).toBe(1);
  });

  it("asks again after the delay of a denial", async () => {
    const { clock, controller, run, scopeOf, task } = setupShared(
      () => rate(5),
      { globalConcurrency: 1 },
    );
    const scope = scopeOf("a");
    scope.onClaim = () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: milliseconds(50) },
      });
    void run(call(1, "a"));
    await clock.advance(49);
    expect(scope.claims).toHaveLength(1);
    expect(controller.canStartNow({ group: "local" })).toBe(true);
    scope.onClaim = undefined;
    await clock.advance(1);
    expect(task.started).toEqual([1]);
  });

  // D-199: a scope that is slow to deny must not take every slot first
  it("puts a denied group behind the calls that wait by then", async () => {
    const { clock, finishAll, run, scopeOf, task } = setupShared(
      () => rate(5),
      { globalConcurrency: 1 },
    );
    const scope = scopeOf("a");
    scope.onClaim = () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: milliseconds(10) },
      });
    void run(call(1, "a"));
    void run(call(2, "local b"));
    void run(call(3, "local c"));
    await settle();
    expect(task.started).toEqual([2]);
    await clock.advance(10);
    void run(call(4, "local b"));
    void run(call(5, "a"));
    scope.onClaim = undefined;
    await finishAll();
    expect(task.started).toEqual([2, 3]);
    expect(scope.claims).toHaveLength(1);
    await finishAll();
    expect(task.started).toEqual([2, 3, 1]);
    // A grant gives the group its old place back.
    await finishAll();
    expect(task.started).toEqual([2, 3, 1, 4]);
    await finishAll();
    expect(task.started).toEqual([2, 3, 1, 4, 5]);
  });

  it("follows the priority of a denied group when that changes", async () => {
    const { finishAll, run, scopeOf, task } = setupShared(() => rate(5), {
      globalConcurrency: 1,
    });
    const scope = scopeOf("a");
    scope.onClaim = () => WAIT;
    const urgent = new AbortController();
    void run(call(1, "a"));
    void run(call(2, "a"), { priority: 2, signal: urgent.signal });
    await settle();
    void run(call(3, "local b"));
    void run(call(4, "local b"), { priority: 1 });
    scope.onClaim = undefined;
    scope.signal();
    await settle();
    // The group is in line with its urgent call. Without that one, "b" is first.
    urgent.abort();
    for (let turn = 0; turn < 3; turn++) await finishAll();
    expect(task.started).toEqual([3, 4, 1]);
  });

  it("keeps the priority of a denied group", async () => {
    const { clock, finishAll, run, scopeOf, task } = setupShared(
      () => rate(5),
      { globalConcurrency: 1 },
    );
    const scope = scopeOf("a");
    scope.onClaim = () =>
      answerOf({
        type: "denied",
        retry: { type: "after", delay: milliseconds(10) },
      });
    void run(call(1, "a"), { priority: 1 });
    void run(call(2, "local b"));
    void run(call(3, "local c"));
    await clock.advance(10);
    scope.onClaim = undefined;
    await finishAll();
    expect(task.started).toEqual([2, 1]);
  });

  it("holds a slot while the scope decides, and no longer", async () => {
    const { controller, run, scopeOf, task } = setupShared(() => rate(5), {
      globalConcurrency: 1,
    });
    const scope = scopeOf("a");
    scope.isPaused = true;
    const abort = new AbortController();
    const leaving = run(call(1, "a"), { signal: abort.signal });
    await settle();
    void run(call(2, "local"));
    await settle();
    expect(task.started).toEqual([]);
    expect(controller.snapshot()).toMatchObject({ queued: 2, inFlight: 0 });
    abort.abort();
    expect(await leaving).toMatchObject({ error: { stage: "queued" } });
    await settle();
    expect(task.started).toEqual([]);
    scope.answer();
    await settle();
    expect(task.started).toEqual([2]);
    expect(scope.held).toBe(0);
  });

  it("uses every slot again after any number of denials", async () => {
    const { finishAll, run, scopeOf, task } = setupShared(() => rate(5), {
      globalConcurrency: 3,
    });
    for (let round = 0; round < 20; round++) {
      const scope = scopeOf("a");
      scope.onClaim = () => WAIT;
      const abort = new AbortController();
      for (let id = 0; id < 4; id++) {
        void run(call(id, "a"), { signal: abort.signal });
      }
      await settle();
      abort.abort();
      await settle();
      scope.onClaim = undefined;
      scope.signal();
      await settle();
    }
    expect(task.started).toEqual([]);
    for (let id = 10; id < 16; id++) {
      void run(call(id, id % 2 ? "a" : "local"));
    }
    await settle();
    expect(task.running).toBe(3);
    await finishAll();
    expect(task.started).toHaveLength(6);
    expect(task.peak).toBe(3);
  });
});

describe("health and the snapshot of the owner", () => {
  // SP-010, SP-011, SP-018
  it("names the group that lost its scope and the one that has it back", async () => {
    const { controller, finishAll, ofType, run, scopeOf, task } = setupShared();
    const scope = scopeOf("a");
    scope.instances = 2;
    scope.onClaim = () => Promise.reject(new Error("down"));
    void run(call(1, "a"));
    void run(call(2, "b"));
    await settle();
    // Losing the backend stops no group.
    expect(task.started).toHaveLength(2);
    const ids = { controllerId: controller.id, group: "a" };
    expect(ofType("synchronization-failed")).toMatchObject([
      { ...ids, operation: "claim" },
    ]);
    expect(ofType("synchronization-degraded")).toMatchObject([
      { ...ids, instances: 2 },
    ]);
    scope.onClaim = undefined;
    await finishAll();
    void run(call(3, "a"));
    await settle();
    expect(ofType("synchronization-recovered")).toMatchObject([ids]);
    expect(ofType("synchronization-degraded")).toHaveLength(1);
  });

  // SP-018: every group starts healthy for a listener, and its eviction ends that
  it("announces a group that starts degraded, and again when it comes back", async () => {
    const { clock, controller, events, finishAll, run, scopeOf } =
      setupShared();
    const ids = { controllerId: controller.id, group: "a" };
    const health = () =>
      events
        .map((it) => it.type)
        .filter((it) => /^group-|-(degraded|recovered)$/.test(it));
    const scope = scopeOf("a");
    scope.instances = 2;
    scope.health = "degraded";
    void run(call(1));
    expect(events.slice(0, 2)).toMatchObject([
      { ...ids, type: "group-created" },
      { ...ids, type: "synchronization-degraded", instances: 2 },
    ]);
    await finishAll();
    await clock.advance(TTL);
    void run(call(2));
    await finishAll();
    const once = ["group-created", "synchronization-degraded"];
    expect(health()).toEqual([...once, "group-evicted", ...once]);

    scope.setHealth("healthy");
    await clock.advance(TTL);
    void run(call(3));
    await finishAll();
    expect(health().slice(5)).toEqual([
      "synchronization-recovered",
      "group-evicted",
      "group-created",
    ]);
  });

  it("sums up the groups that exist and have a scope", async () => {
    const { clock, controller, finishAll, run, scopeOf } = setupShared();
    const now = () => controller.snapshot().synchronization;
    void run(call(1, "local"));
    expect(now()).toEqual({ type: "none" });
    scopeOf("a").instances = 3;
    scopeOf("b").instances = 3;
    scopeOf("c").instances = 2;
    scopeOf("c").mode = "loose";
    void run(call(2, "a"));
    void run(call(3, "b"));
    const accurate = {
      type: "coordinated",
      mode: "accurate",
      health: "healthy",
      instances: 3,
    };
    expect(now()).toEqual(accurate);
    expect(Object.isFrozen(now())).toBe(true);
    scopeOf("b").setHealth("degraded");
    expect(now()).toEqual({ ...accurate, health: "degraded" });
    scopeOf("b").setHealth("healthy");
    void run(call(4, "c"));
    expect(now()).toEqual({
      ...accurate,
      mode: "loose",
      instances: undefined,
    });
    await finishAll();
    await clock.advance(TTL);
    expect(now()).toEqual({ type: "none" });
  });
});

describe("closing groups with a scope", () => {
  // DGC-023, LC-007
  it.each(["drain", "cancel-pending"] as const)(
    "gives back every claim with %s",
    async (mode) => {
      const { clock, controller, finishAll, run, scopeOf } = setupShared(
        () => rate(1),
        { globalConcurrency: 2 },
      );
      scopeOf("b").isPaused = true;
      const calls = [
        run(call(1, "a")),
        run(call(2, "a")),
        run(call(3, "b")),
        run(call(4, "b")),
      ];
      await settle();
      let isClosed = false;
      const closed = controller.close({ mode }).then(() => (isClosed = true));
      await finishAll();
      expect(isClosed).toBe(false);
      scopeOf("b").isPaused = false;
      scopeOf("b").answer();
      for (let turn = 0; turn < 4; turn++) await finishAll();
      await closed;
      const succeeded = (await Promise.all(calls)).filter((it) => it.ok);
      expect(succeeded).toHaveLength(mode === "drain" ? 4 : 0);
      for (const key of ["a", "b"]) {
        expect(scopeOf(key)).toMatchObject({ held: 0, listeners: 0 });
      }
      expect(clock.pendingTimers).toBe(0);
    },
  );
});

// D-199, LC-007
it.each([undefined, 2])(
  "cancel-pending ends with a scope that never answers (global limit %s)",
  async (globalConcurrency) => {
    const { clock, controller, finishAll, run, scopeOf, task } = setupShared(
      () => rate(1),
      { globalConcurrency },
    );
    scopeOf("silent").onClaim = () => new Promise(() => undefined);
    void run(call(1, "b"));
    await settle();
    const calls = [run(call(2, "silent")), run(call(3, "silent"))];
    await settle();
    let isClosed = false;
    const closed = controller
      .close({ mode: "cancel-pending" })
      .then(() => (isClosed = true));
    for (const result of await Promise.all(calls)) {
      expect(result).toMatchObject({
        error: { type: "cancelled", stage: "queued", reason: "shutdown" },
      });
    }
    await finishAll();
    await clock.advance(1_999);
    expect(isClosed).toBe(false);
    await clock.advance(1);
    await closed;
    expect(task.started).toEqual([1]);
    expect(controller.snapshot()).toMatchObject({
      state: "closed",
      activeGroups: 0,
      queued: 0,
    });
    expect(clock.pendingTimers).toBe(0);
  },
);

const lose = (): never => {
  throw new Error("lost");
};

/** A small generator, so that a failure can be repeated from its seed. */
const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
};

describe("random traffic over shared groups", () => {
  // DGC-018, SP-029, SP-030
  it.each(Array.from({ length: 20 }, (_, seed) => seed + 1))(
    "keeps the limits and loses no slot (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const keys = ["a", "b", "t", "local"];
      const { clock, controller, finishAll, ofType, run, scopeOf, task } =
        setupShared((key) => (key === "t" ? perSecond(3) : rate(2)), {
          globalConcurrency: 3,
        });
      const results: Promise<unknown>[] = [];
      const aborts: AbortController[] = [];
      for (let step = 0; step < 400; step++) {
        const key = keys[random(3)] ?? "a";
        const scope = scopeOf(key);
        const action = random(12);
        if (action < 5) {
          const abort = new AbortController();
          aborts.push(abort);
          const id = results.length;
          const tenant = keys[random(4)];
          results.push(run(call(id, tenant), { signal: abort.signal }));
        } else if (action < 6) aborts[random(aborts.length)]?.abort();
        else if (action < 7) task.succeedAll();
        else if (action < 8) scope.isPaused = !scope.isPaused;
        else if (action < 9) scope.answer();
        else if (action < 10) {
          scope.onClaim = scope.onClaim === undefined ? lose : undefined;
        } else if (action < 11) scope.signal();
        else await clock.advance(random(3 * TTL));
        if (random(2) === 0) await settle();
      }
      for (const key of keys.slice(0, 3)) {
        const scope = scopeOf(key);
        scope.onClaim = undefined;
        scope.isPaused = false;
        scope.answer();
      }
      while (controller.snapshot().queued + controller.snapshot().inFlight) {
        await finishAll();
        await clock.advance(100);
      }
      await Promise.all(results);
      // Every slot is free again.
      const last = [0, 1, 2, 3].map((id) => run(call(10_000 + id, "local")));
      for (const id of [0, 1]) void run(call(20_000 + id, "a"));
      await settle();
      expect(task.running).toBe(3);
      for (let turn = 0; turn < 4; turn++) await finishAll();
      await Promise.all(last);
      expect(task.peak).toBe(3);

      await clock.advance(20 * TTL);
      expect(controller.snapshot().activeGroups).toBe(0);
      expect(ofType("group-evicted").length).toBe(
        ofType("group-created").length,
      );
      for (const key of keys.slice(0, 3)) {
        expect(scopeOf(key).listeners).toBe(0);
        // Spent credits are never given back.
        if (key !== "t") expect(scopeOf(key).held).toBe(0);
      }
      await controller.close().orThrow();
      expect(clock.pendingTimers).toBe(0);
    },
  );
});
