import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  milliseconds,
  minutes,
  seconds,
} from "../src/index.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { perMinute, setupThroughput } from "./support/synchronized.js";
import { item, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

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
  it("raises the limit once every controller has claimed with it", async () => {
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
    expect(busy.task.started).toEqual([1, 2]);
    // The scope learns of an update with the next call.
    void idle.run(item(10));
    await settle();
    const started = () => [...busy.task.started, ...idle.task.started.slice(1)];
    expect(started()).toHaveLength(1 + 3);
    await clock.advance(60_000);
    expect(started()).toHaveLength(1 + 3 + 3);
  });

  it("asks again at once after an update, and not when the old rule said", async () => {
    const { clock, controller, run, task } = setupThroughput({ limit: 1 });
    void run(item(1));
    void run(item(2));
    await clock.advance(1_000);
    await controller.update({ ...perMinute(1), per: seconds(5) }).orThrow();
    // The scope learns of it with the first claim that the new rule allows here,
    // and then gives no credit for the time before.
    await clock.advance(8_999);
    expect(task.started).toEqual([1]);
    await clock.advance(1);
    expect(task.started).toEqual([1, 2]);
  });

  // SP-015
  it("keeps its old limit in force until it claims under the new one", async () => {
    const clock = new VirtualClock();
    const provider = createInMemorySynchronization({ clock });
    const connect = (limit: number) =>
      setupThroughput(
        { limit },
        clock,
        new ScriptedScope(provider.scope("api")),
      );
    const [idle, busy] = [connect(5), connect(10)];
    void idle.run(item(0));
    await settle();
    await idle.controller.update(perMinute(3)).orThrow();
    expect(idle.scope.forgotten).toEqual([]);
    await clock.advance(60_000);
    for (let id = 1; id < 30; id++) void busy.run(item(id));
    await settle();
    expect(busy.task.started).toHaveLength(5);

    void idle.run(item(30));
    await clock.advance(60_000);
    expect(busy.task.started.length + idle.task.started.length).toBe(1 + 5 + 3);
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
