import { describe, expect, it } from "vitest";
import { call, rate, setup, TTL } from "./support/dynamic-groups.js";
import { ScriptedScope } from "./support/scripted-scope.js";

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
