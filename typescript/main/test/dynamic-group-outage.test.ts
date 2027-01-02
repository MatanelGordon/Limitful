import { describe, expect, it } from "vitest";
import { minutes } from "../src/index.js";
import { call, rate, setup, TTL } from "./support/dynamic-groups.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { settle } from "./support/virtual-clock.js";

const down = () => Promise.reject(new Error("down"));

/** Groups whose scopes grant claims but do not take them back. */
function setupOutage(maxActiveGroups = 10) {
  const scopes = new Map<string, ScriptedScope>();
  const scopeOf = (key: string): ScriptedScope => {
    let scope = scopes.get(key);
    if (scope === undefined) {
      scope = new ScriptedScope();
      scope.onRelease = down;
      scopes.set(key, scope);
    }
    return scope;
  };
  const base = setup({
    maxActiveGroups,
    configureGroup: (key) => ({ ...rate(), synchronization: scopeOf(key) }),
  });
  return { ...base, scopeOf };
}

describe("a group that is evicted in an outage", () => {
  // SP-018: an outage must not fill the places for groups
  it("leaves its failed releases to the owner, which repeats them", async () => {
    const { clock, controller, finishAll, ofType, run, scopeOf, task } =
      setupOutage(2);
    void run(call(1, "a"));
    void run(call(2, "b"));
    await finishAll();
    await clock.advance(TTL);
    expect(ofType("group-evicted").length).toBe(2);
    void run(call(3, "c"));
    await finishAll();
    expect(task.started).toEqual([1, 2, 3]);
    await clock.advance(30 * TTL);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 0,
      synchronization: { health: "degraded" },
    });

    for (const key of ["a", "b", "c"]) scopeOf(key).onRelease = undefined;
    await clock.advance(10_000);
    for (const key of ["a", "b", "c"]) {
      expect(scopeOf(key).held).toBe(0);
      expect(scopeOf(key).listeners).toBe(0);
      expect(scopeOf(key).forgotten).toHaveLength(1);
    }
    expect(controller.snapshot().synchronization).toEqual({ type: "none" });
    expect(clock.pendingTimers).toBe(0);
  });

  // LC-007
  it("does not keep the owner open if its releases never work", async () => {
    const { clock, controller, finishAll, run, scopeOf } = setupOutage();
    const scope = scopeOf("a");
    void run(call(1));
    await finishAll();
    await clock.advance(5 * TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
    const before = scope.releases.length;
    await controller.close().orThrow();
    expect(scope.releases).toHaveLength(before + 1);
    expect(clock.pendingTimers).toBe(0);
  });

  // SP-018
  it("stops asking scopes once very many releases are open", async () => {
    const scope = new ScriptedScope();
    scope.onRelease = down;
    const { clock, controller } = setup({
      configureGroup: () => ({ ...rate(10_000), synchronization: scope }),
      maxActiveGroups: 400,
    });
    const run = controller.wrap(async () => {});
    for (let round = 0; round < 4; round++) {
      const results = await Promise.all(
        Array.from({ length: 400 }, (_, id) => run(call(id, `${round}/${id}`))),
      );
      expect(results.every(({ ok }) => ok)).toBe(true);
      await clock.advance(TTL);
    }
    expect(scope.claims.length).toBeGreaterThan(1_000);
    expect(scope.claims.length).toBeLessThan(1_024 + 400);
    await controller.close().orThrow();
  });
});

/** One key has `bad` for its scope, every other key has `good`. */
function setupOneBroken() {
  const good = new ScriptedScope();
  const bad = new ScriptedScope();
  bad.onClaim = down;
  bad.onRelease = down;
  const base = setup({
    // Longer than the tests wait, so that each key keeps its group.
    idleTimeToLive: minutes(1),
    configureGroup: (key) => ({
      ...rate(key.startsWith("bad") ? 10_000 : 1),
      synchronization: key.startsWith("bad") ? bad : good,
    }),
  });
  /** Leaves more releases of `bad` open than one scope may have. */
  const fill = async () => {
    for (let id = 1; id <= 1_100; id++) void base.run(call(id, "bad"));
    await base.finishAll();
  };
  /** The groups that have announced `type`, in order. */
  const announced = (type: string) =>
    base.events
      .filter((it) => it.type === type)
      .map((it) => (it as { group?: string }).group);
  const degraded = () => announced("synchronization-degraded");
  return { ...base, good, bad, fill, announced, degraded };
}

describe("a scope that cannot release, next to healthy ones", () => {
  // SP-018, SP-029: healthy groups keep to the shared limit
  it("does not stop the other groups from asking their own", async () => {
    const { clock, degraded, fill, good, run, task } = setupOneBroken();
    // Another process holds the only slot of the good scope.
    await good.claim(
      {
        type: "concurrency",
        identity: { controllerId: "other", jobId: "j", reservation: 1 },
        limit: 1,
      },
      { signal: new AbortController().signal },
    );
    void run(call(0, "good"));
    await clock.advance(10);
    await fill();
    const asked = good.claims.length;
    // A group that is new, and one that has been answered before.
    void run(call(5_000, "good2"));
    void run(call(6_000, "good"));
    await clock.advance(10_000);
    expect(task.started.filter((id) => id === 0 || id >= 5_000)).toEqual([]);
    expect(good.claims.length).toBeGreaterThan(asked);
    expect(degraded()).toEqual(["bad"]);
  });

  // SP-011, SP-018
  it("announces a group that stops asking, until it asks again", async () => {
    const { announced, bad, clock, degraded, fill, finishAll, run, task } =
      setupOneBroken();
    await fill();
    const asked = bad.claims.length;
    void run(call(5_000, "bad2"));
    await finishAll();
    expect(task.started).toContain(5_000);
    expect(bad.claims).toHaveLength(asked);
    expect(degraded()).toEqual(["bad", "bad2"]);

    bad.onClaim = undefined;
    bad.onRelease = undefined;
    await clock.advance(10_000);
    for (let round = 0; round < 50; round++) await settle();
    void run(call(6_000, "bad2"));
    await finishAll();
    expect(bad.claims.length).toBeGreaterThan(asked);
    expect(announced("synchronization-recovered")).toContain("bad2");
  });
});

/**
 * `good` allows one job at a time. Every other key has a scope of its own that
 * does not take back, until `repair()`. One of a `dead` key does not grant either.
 */
function setupMany(maxActiveGroups = 10) {
  const good = new ScriptedScope();
  const broken: ScriptedScope[] = [];
  const base = setup({
    maxActiveGroups,
    configureGroup: (key) => {
      if (key.startsWith("good")) return { ...rate(), synchronization: good };
      const scope = new ScriptedScope();
      if (key.startsWith("dead")) scope.onClaim = down;
      scope.onRelease = down;
      broken.push(scope);
      return { ...rate(10_000), synchronization: scope };
    },
  });
  const started: string[] = [];
  const run = base.controller.wrap(
    async ({ tenant }: { id: number; tenant: string }) => {
      started.push(tenant);
    },
  );
  /** Runs `count` jobs of one key, which leaves as many releases open. */
  const leave = async (key: string, count: number) => {
    const results = await Promise.all(
      Array.from({ length: count }, (_, id) => run(call(id, key))),
    );
    expect(results.every(({ ok }) => ok)).toBe(true);
  };
  /** Leaves as many releases open as all scopes together may have, or more. */
  const fill = async (prefix = "full") => {
    for (let key = 0; key < 5; key++) await leave(`${prefix}${key}`, 1_000);
  };
  /** Makes every broken scope work, and says how many releases arrive then. */
  const repair = async () => {
    const before = broken.map((it) => it.releases.length);
    for (const it of broken) it.onRelease = undefined;
    await base.clock.advance(20_000);
    for (let round = 0; round < 50; round++) await settle();
    return broken.reduce(
      (sum, it, at) => sum + it.releases.length - (before[at] ?? 0),
      0,
    );
  };
  return { ...base, good, broken, started, run, leave, fill, repair };
}

describe("very many open releases in all groups together", () => {
  // SP-018, SP-029: what others cannot give back never opens a healthy limit
  it("keeps a new healthy group to its shared limit", async () => {
    const { clock, fill, good, ofType, run, started } = setupMany();
    // Another process holds the only slot of the good scope.
    await good.claim(
      {
        type: "concurrency",
        identity: { controllerId: "other", jobId: "j", reservation: 1 },
        limit: 1,
      },
      { signal: new AbortController().signal },
    );
    await fill();
    void run(call(0, "good"));
    await clock.advance(10_000);
    expect(good.claims.length).toBeGreaterThan(1);
    expect(started).not.toContain("good");
    expect(
      ofType("synchronization-degraded").map(
        (it) => (it as { group?: string }).group,
      ),
    ).not.toContain("good");
  });

  // SP-018: a healthy group gets its slot back
  it("still repeats a failed release of a healthy group", async () => {
    const { clock, fill, good, run } = setupMany();
    await fill();
    good.onRelease = down;
    await run(call(0, "good")).orThrow();
    good.onRelease = undefined;
    await clock.advance(10_000);
    expect(good.claims).toHaveLength(1);
    expect(good.releases.length).toBeGreaterThan(1);
    expect(good.held).toBe(0);
  });

  // SP-018: large groups make room, not a small one that has waited longer
  it("keeps the releases of a small group after an outage", async () => {
    const { broken, fill, leave, repair } = setupMany(20);
    await leave("small", 2);
    await fill();
    await repair();
    expect(broken[0]?.held).toBe(0);
  });

  // SP-018: a release of a claim without an answer is repeated too
  it("repeats the release of a small group whose claim failed", async () => {
    const { clock, fill, good, run } = setupMany(20);
    await fill();
    const claim = good.claim;
    // The backend grants, but its answer is lost.
    good.claim = async (request, options) => {
      await claim(request, options);
      throw new Error("timeout");
    };
    good.onRelease = down;
    await run(call(0, "good")).orThrow();
    good.claim = claim;
    good.onRelease = undefined;
    await clock.advance(10_000);
    expect(good.releases.length).toBeGreaterThan(1);
    expect(good.held).toBe(0);
  });

  // SP-018: a slot that is surely taken matters more than one that may be
  it("gives up claims without an answer first within a scope", async () => {
    const { broken, leave, repair } = setupMany(20);
    // One release of a granted claim, older than all others of its scope.
    await leave("mixed", 1);
    const mixed = broken[0];
    if (mixed !== undefined) mixed.onClaim = down;
    await leave("mixed", 999);
    for (let key = 0; key < 4; key++) await leave(`full${key}`, 900);
    await repair();
    expect(mixed?.held).toBe(0);
  });

  // SP-018: the open releases stay bounded, also when keys come and go
  it("gives up the releases that have waited longest, and says so", async () => {
    const { broken, clock, controller, leave, ofType, repair } = setupMany(501);
    for (let round = 0; round < 12; round++) {
      await Promise.all(
        Array.from({ length: 500 }, (_, id) => leave(`${round}/${id}`, 1)),
      );
      await clock.advance(TTL);
    }
    expect(broken).toHaveLength(6_000);
    // Every scope is asked, whatever the others have open.
    expect(broken.every((it) => it.claims.length === 1)).toBe(true);
    const givenUp = ofType("synchronization-failed").filter((it) =>
      String(it.error).includes("Gave up"),
    );
    expect(givenUp).toHaveLength(6_000 - 4_096);
    // A group that has nothing open any more does not stay degraded.
    expect(ofType("synchronization-recovered")).toHaveLength(6_000 - 4_096);
    // A group with nothing left to give back is gone.
    await clock.advance(5 * TTL);
    expect(broken.filter((it) => it.listeners > 0)).toHaveLength(4_096);
    expect(await repair()).toBe(4_096);
    await controller.close().orThrow();
    expect(clock.pendingTimers).toBe(0);
  });
});
