import { describe, expect, it } from "vitest";
import {
  createGroupedRateController,
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  minutes,
  seconds,
  type SynchronizationScope,
} from "../src/index.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { item, type Item, ManualTask } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

/** Rows of docs/testing.md about synchronization that no other test proved in full. */

const lost = () => Promise.reject(new Error("connection lost"));

const limits = {
  rate: (synchronization: SynchronizationScope) =>
    createRateController({
      concurrency: 6,
      clock: new VirtualClock(0),
      synchronization,
    }),
  throughput: (synchronization: SynchronizationScope) =>
    createThroughputController({
      limit: 6,
      per: minutes(1),
      strategy: { type: "sliding-window" },
      clock: new VirtualClock(0),
      synchronization,
    }),
  grouped: (synchronization: SynchronizationScope) =>
    createGroupedRateController({
      groups: { even: { concurrency: 4 }, odd: { concurrency: 4 } },
      groupBy: ({ id }: Item) => (id % 2 === 0 ? "even" : "odd"),
      globalConcurrency: 6,
      clock: new VirtualClock(0),
      synchronization,
    }),
} as const;
const kinds = Object.keys(limits) as (keyof typeof limits)[];

const start = (kind: keyof typeof limits, scope: ScriptedScope) => {
  const controller = limits[kind](scope);
  const task = new ManualTask();
  const wrap = controller.wrap as ReturnType<
    typeof createRateController
  >["wrap"];
  return { controller, run: wrap(task.run), task };
};

describe("an outage", () => {
  // SP-018: half of every limit, because two instances were known
  it("leaves a grouped controller its share of each limit", async () => {
    const scope = new ScriptedScope();
    scope.instances = 2;
    scope.onClaim = lost;
    const { controller, run, task } = start("grouped", scope);
    for (const id of [0, 2, 4, 6, 8, 10]) void run(item(id));
    await settle();
    // The group's share is 2, and it does not use up the global share of 3.
    expect(task.started).toEqual([0, 2]);
    for (const id of [1, 3, 5]) void run(item(id));
    await settle();
    expect(task.started).toEqual([0, 2, 1]);
    for (let turn = 0; turn < 9; turn++) {
      task.succeedAll();
      await settle();
    }
    expect(task.started).toHaveLength(9);
    expect(task.peak).toBe(3);
    expect(controller.snapshot()).toMatchObject({ inFlight: 0, queued: 0 });
  });

  // SP-021: nothing is known about other instances, so the full limit applies
  it.each(kinds)("at the start gives %s its configured limit", async (kind) => {
    const scope = new ScriptedScope();
    scope.instances = undefined;
    scope.health = "degraded";
    scope.onClaim = lost;
    const { controller, run, task } = start(kind, scope);
    for (let id = 0; id < 12; id++) void run(item(id));
    await settle();
    expect(task.started).toHaveLength(6);
    expect(controller.snapshot().synchronization).toMatchObject({
      health: "degraded",
      instances: undefined,
    });
  });

  // SP-012, as far as the core decides: a recovery gives nothing by itself.
  // What the scope reconciles first is tested with its provider.
  it("ends with the scope in charge of every further start", async () => {
    const shared = createInMemorySynchronization().scope("api");
    const other = start("rate", new ScriptedScope(shared));
    for (let id = 0; id < 6; id++) void other.run(item(id));
    await settle();
    expect(other.task.running).toBe(6);

    const scope = new ScriptedScope(shared);
    scope.instances = 2;
    scope.onClaim = lost;
    const { run, task } = start("rate", scope);
    for (let id = 0; id < 9; id++) void run(item(id));
    await settle();
    expect(task.running).toBe(3);

    scope.onClaim = undefined;
    scope.signal();
    await settle();
    expect(task.started).toHaveLength(3);
    // All six slots are in use elsewhere, so an ending local task frees none.
    task.succeedAll();
    await settle();
    expect(task.running).toBe(0);
    other.task.succeed(0);
    other.task.succeed(1);
    await settle();
    expect(task.running).toBe(2);
    expect(other.task.running).toBe(4);
  });
});

const rule = (limit: number) => ({
  limit,
  per: seconds(60),
  strategy: { type: "fixed-window" as const },
});

describe("two scopes of one provider", () => {
  // SP-009: a newer configuration counts in its own scope only
  it.each([
    ["the same scope", "a", 3],
    ["another scope", "b", 5],
  ])("keep their configuration epochs: %s", async (_, name, expected) => {
    const clock = new VirtualClock(0);
    const provider = createInMemorySynchronization({ clock });
    const updated = createThroughputController({
      ...rule(5),
      clock,
      synchronization: provider.scope("a"),
    });
    await updated.update(rule(3)).orThrow();
    const runUpdated = updated.wrap((it: Item) => it.id);
    await runUpdated(item(0)).orThrow();

    const old = createThroughputController({
      ...rule(5),
      clock,
      synchronization: provider.scope(name),
    });
    const task = new ManualTask();
    const run = old.wrap(task.run);
    for (let id = 1; id <= 20; id++) void run(item(id));
    await settle();
    // The first window may be used in part. The second one shows the limit.
    const before = task.started.length;
    await clock.advance(60_000);
    expect(task.started.length - before).toBe(expected);
  });
});
