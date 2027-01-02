import { describe, expect, it } from "vitest";
import { createInMemorySynchronization, type Duration } from "../src/index.js";
import { answerOf, ScriptedScope } from "./support/scripted-scope.js";
import { setupRate } from "./support/synchronized.js";
import { item } from "./support/tasks.js";
import { settle } from "./support/virtual-clock.js";

const down = () => {
  throw new Error("down");
};

const never = () => new Promise(() => {});

describe("a release that fails", () => {
  // SP-007, SP-029: a slot is never lost for good
  it("is repeated, so that waiting and other work can go on", async () => {
    const backend = createInMemorySynchronization().scope("x");
    const scope = new ScriptedScope(backend);
    const other = setupRate({ concurrency: 1 }, new ScriptedScope(backend));
    const { clock, controller, run, task, types } = setupRate(
      { concurrency: 1 },
      scope,
    );
    void run(item(1));
    await settle();
    void run(item(2));
    scope.onRelease = () => Promise.resolve({ ok: false, error: down });
    task.succeed(1);
    await settle();
    scope.onRelease = undefined;
    expect(task.started).toEqual([1]);
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "degraded",
    });
    expect(types()).toContain("synchronization-degraded");

    await clock.advance(100);
    expect(task.started).toEqual([1, 2]);
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "healthy",
    });
    expect(types()).toContain("synchronization-recovered");
    task.succeed(2);
    await settle();
    void other.run(item(3));
    await settle();
    expect(other.task.started).toEqual([3]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("is repeated less and less often, and for one claim at a time", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 5 });
    for (let id = 0; id < 5; id++) void run(item(id));
    await settle();
    scope.onRelease = down;
    task.succeedAll();
    await settle();
    expect(scope.releases).toHaveLength(5);
    await clock.advance(60_000);
    const repeated = scope.releases.length - 5;
    expect(repeated).toBeGreaterThan(8);
    expect(repeated).toBeLessThan(15);

    scope.onRelease = undefined;
    await clock.advance(10_000);
    expect(scope.held).toBe(0);
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not keep other claims from being returned", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 3 });
    for (let id = 0; id < 3; id++) void run(item(id));
    await settle();
    scope.onRelease = down;
    task.succeedAll();
    await settle();
    const release = scope.release.bind(scope);
    scope.onRelease = undefined;
    scope.release = (claim, options) =>
      claim.request.identity.reservation === 1
        ? down()
        : release(claim, options);
    await clock.advance(1_000);
    expect(scope.held).toBe(1);
  });

  it("is repeated as soon as the scope has recovered", async () => {
    const { clock, run, scope, task, types } = setupRate({ concurrency: 1 });
    void run(item(1));
    await settle();
    scope.onRelease = down;
    task.succeed(1);
    await settle();
    scope.setHealth("degraded");
    await clock.advance(30_000);
    const before = scope.releases.length;
    scope.onRelease = undefined;
    scope.setHealth("healthy");
    await clock.advance(100);
    expect(scope.releases.length - before).toBe(1);
    expect(scope.held).toBe(0);
    expect(types().filter((it) => /degraded|recovered/.test(it))).toEqual([
      "synchronization-degraded",
      "synchronization-recovered",
    ]);
  });

  it("does not cause a busy loop if the scope signals with every failure", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 1 });
    void run(item(1));
    await settle();
    scope.onRelease = () => {
      scope.signal();
      return Promise.reject(new Error("down"));
    };
    task.succeed(1);
    await clock.advance(1_000);
    expect(scope.releases.length).toBeLessThanOrEqual(12);
  });

  it("is not repeated more often because this controller is busy", async () => {
    const { clock, controller, scope } = setupRate({ concurrency: 2 });
    scope.instances = 2;
    scope.onClaim = down;
    scope.onRelease = down;
    // The share is one task, so there is always a denied call, and every end
    // makes the local share signal.
    const run = controller.wrap(
      () => new Promise((resolve) => clock.setTimer(() => resolve(1), 50)),
    );
    const calls = Array.from({ length: 100 }, () => run({}));
    await clock.advance(10_000);
    expect((await Promise.all(calls)).every(({ ok }) => ok)).toBe(true);
    const released = scope.releases.map((it) => it.request.identity);
    const repeated = released.length - new Set(released).size;
    expect(repeated).toBeGreaterThan(3);
    expect(repeated).toBeLessThan(12);
  });

  it("is repeated soon when somebody else frees capacity", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 1 });
    void run(item(1));
    await settle();
    scope.onRelease = down;
    task.succeed(1);
    await clock.advance(30_000);
    const before = scope.releases.length;
    scope.signal();
    await clock.advance(100);
    expect(scope.releases.length).toBe(before + 1);
  });

  it("goes out with a few others at a time", async () => {
    const { clock, run, scope, task } = setupRate({ concurrency: 100 });
    for (let id = 0; id < 100; id++) void run(item(id));
    await settle();
    scope.onRelease = down;
    task.succeedAll();
    await settle();
    let underWay = 0;
    let peak = 0;
    const { release } = scope;
    scope.onRelease = undefined;
    scope.release = async (claim, options) => {
      peak = Math.max(peak, ++underWay);
      await new Promise<void>((done) => clock.setTimer(done, 5));
      underWay--;
      return release(claim, options);
    };
    await clock.advance(1_000);
    expect(scope.held).toBe(0);
    expect(peak).toBeGreaterThan(1);
    expect(peak).toBeLessThanOrEqual(8);
  });

  // LC-007: the provider has given back everything itself
  it("is over once the provider has been closed", async () => {
    const { clock, controller, run, scope, task, types } = setupRate();
    void run(item(1));
    await settle();
    scope.onRelease = () =>
      Promise.resolve({ ok: false, error: { type: "synchronization-closed" } });
    task.succeed(1);
    await clock.advance(60_000);
    expect(scope.releases).toHaveLength(1);
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "healthy",
    });
    expect(types()).not.toContain("synchronization-failed");
    expect(clock.pendingTimers).toBe(0);
  });

  it("is repeated once more before closing", async () => {
    const { clock, controller, run, scope, task } = setupRate();
    void run(item(1));
    void run(item(2));
    await settle();
    scope.onRelease = down;
    task.succeedAll();
    await settle();
    scope.onRelease = undefined;
    await controller.close().orThrow();
    expect(scope.held).toBe(0);
    expect(scope.releases).toHaveLength(4);
    expect(clock.pendingTimers).toBe(0);
  });

  it("does not keep a controller open if it fails again", async () => {
    const { clock, controller, run, scope, task } = setupRate();
    void run(item(1));
    await settle();
    scope.onRelease = down;
    const closing = controller.close();
    task.succeed(1);
    await closing.orThrow();
    expect(scope.releases).toHaveLength(2);
    expect(clock.pendingTimers).toBe(0);
  });

  // SP-018, SP-030
  it("stops claims during a long outage, and only until releases work", async () => {
    const { clock, controller, scope, types } = setupRate({
      concurrency: 50,
      maxQueued: 5_000,
    });
    scope.onClaim = down;
    scope.onRelease = down;
    const run = controller.wrap(async () => {});
    const work = (count: number) =>
      Promise.all(Array.from({ length: count }, () => run({})));
    const results = await work(3_000);
    expect(results.every((it) => it.ok)).toBe(true);
    expect(scope.claims.length).toBeLessThan(1_024 + 150);
    const asked = scope.claims.length;
    await work(100);
    expect(scope.claims).toHaveLength(asked);

    scope.onClaim = undefined;
    scope.onRelease = undefined;
    await clock.advance(10_000);
    // A thousand releases, a few at a time.
    for (let round = 0; round < 50; round++) await settle();
    await work(1);
    expect(scope.claims).toHaveLength(asked + 1);
    expect(types().at(-1)).toBe("slot-released");
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "healthy",
    });
  });
});

describe("answers that never come", () => {
  // LC-007
  it("do not keep a controller open when a claim is pending", async () => {
    const { clock, controller, run, scope } = setupRate();
    scope.onClaim = never;
    const call = run(item(1));
    await settle();
    let closed = false;
    void controller
      .close({ mode: "cancel-pending" })
      .then(() => (closed = true));
    expect(await call).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    await clock.advance(1_999);
    expect(closed).toBe(false);
    await clock.advance(1);
    expect(closed).toBe(true);
    expect(scope.releases).toHaveLength(1);
    expect(clock.pendingTimers).toBe(0);
  });

  it("are given back if they come after the close", async () => {
    const { clock, controller, run, scope, task, types } = setupRate();
    scope.isPaused = true;
    void run(item(1));
    await settle();
    const closing = controller.close({ mode: "cancel-pending" });
    await clock.advance(2_000);
    await closing.orThrow();
    const before = types().length;
    scope.answer();
    await settle();
    expect(scope.releases).toHaveLength(2);
    expect(scope.held).toBe(0);
    expect(task.started).toEqual([]);
    expect(types()).toHaveLength(before);
  });

  it("do not keep a controller open when a release is pending", async () => {
    const { clock, controller, run, scope, task, types } = setupRate();
    void run(item(1));
    await settle();
    scope.onRelease = never;
    task.succeed(1);
    await settle();
    const closing = controller.close();
    await clock.advance(2_000);
    await closing.orThrow();
    expect(types().at(-1)).toBe("controller-state-changed");
    expect(clock.pendingTimers).toBe(0);
    expect(scope.releaseSignals.map((it) => it.aborted)).toEqual([true]);
  });

  it("do not keep a release from being sent after the close", async () => {
    const { clock, controller, run, scope } = setupRate();
    scope.isPaused = true;
    void run(item(1));
    await settle();
    const closing = controller.close({ mode: "cancel-pending" });
    await clock.advance(2_000);
    await closing.orThrow();
    scope.answer();
    await settle();
    expect(scope.releaseSignals.map((it) => it.aborted)).toEqual([
      false,
      false,
    ]);
  });
});

describe("the local share", () => {
  // SP-018
  it("uses the last known number of processes", async () => {
    const { controller, run, scope, task } = setupRate({ concurrency: 9 });
    scope.instances = 3;
    void run(item(9));
    await settle();
    task.succeed(9);
    await settle();
    task.started.length = 0;
    scope.instances = undefined;
    scope.onClaim = down;
    for (let id = 0; id < 9; id++) void run(item(id));
    await settle();
    expect(task.started).toHaveLength(3);
    expect(controller.snapshot().synchronization).toMatchObject({
      instances: 3,
    });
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
