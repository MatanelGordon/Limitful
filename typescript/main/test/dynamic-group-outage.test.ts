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

  // SP-018: the open releases stay bounded, however many scopes there are
  it("stops asking new scopes once all together have very many open", async () => {
    const scopes: ScriptedScope[] = [];
    const good = new ScriptedScope();
    const { clock, controller, ofType } = setup({
      maxActiveGroups: 501,
      configureGroup: (key) => {
        if (key === "good") return { ...rate(), synchronization: good };
        const scope = new ScriptedScope();
        scope.onClaim = down;
        scope.onRelease = down;
        scopes.push(scope);
        return { ...rate(), synchronization: scope };
      },
    });
    const run = controller.wrap(async () => {});
    await run(call(0, "good")).orThrow();
    for (let round = 0; round < 12; round++) {
      const results = await Promise.all(
        Array.from({ length: 500 }, (_, id) => run(call(id, `${round}/${id}`))),
      );
      expect(results.every(({ ok }) => ok)).toBe(true);
      await clock.advance(TTL);
    }
    const asked = scopes.filter((it) => it.claims.length > 0).length;
    expect(scopes).toHaveLength(6_000);
    expect(asked).toBeGreaterThan(4_000);
    expect(asked).toBeLessThan(4_096 + 500);
    expect(ofType("synchronization-degraded")).toHaveLength(6_000);

    // A scope that has answered before, and has nothing open, is still asked.
    const before = good.claims.length;
    await run(call(1, "good")).orThrow();
    expect(good.claims).toHaveLength(before + 1);
    await controller.close().orThrow();
  });
});
