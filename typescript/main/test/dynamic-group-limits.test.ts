import { describe, expect, it } from "vitest";
import {
  type DynamicThroughputGroup,
  milliseconds,
  seconds,
  startWithin,
} from "../src/index.js";
import { manualPolicy } from "./support/adaptive.js";
import {
  call,
  perSecond,
  rate,
  type Request,
  setup,
  TTL,
} from "./support/dynamic-groups.js";
import { settle } from "./support/virtual-clock.js";

describe("the limit on active groups", () => {
  // DGC-014, DGC-015, DGC-017, DGC-021
  it("refuses a new group while every group is in use", async () => {
    const { controller, ofType, run, task } = setup({ maxActiveGroups: 2 });
    void run(call(1, "a"));
    void run(call(2, "b"));
    const refused = await run(call(3, "c"), { id: "x" });
    expect(refused).toMatchObject({
      error: { type: "group-capacity-reached", jobId: "x", group: "c" },
    });
    expect(ofType("group-capacity-reached")).toMatchObject([
      { group: "c", jobId: "x", maxActiveGroups: 2 },
    ]);
    expect(ofType("job-rejected")).toMatchObject([
      { reason: "group-capacity-reached" },
    ]);
    void run(call(4, "a"));
    expect(task.started).toEqual([1, 2]);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 2,
      refusedCalls: 1,
      queued: 1,
    });
  });

  it("does not ask the resolver about a group it cannot create", async () => {
    const { configured, run } = setup({ maxActiveGroups: 1 });
    void run(call(1));
    await run(call(2, "b"));
    expect(configured).toEqual(["a"]);
  });

  it("does not evict a group before its time to live", async () => {
    const { finishAll, run } = setup({ maxActiveGroups: 1 });
    void run(call(1));
    await finishAll();
    expect(await run(call(2, "b"))).toMatchObject({
      error: { type: "group-capacity-reached" },
    });
  });

  // DGC-016
  it("sweeps expired groups before it refuses", async () => {
    const { clock, controller, finishAll, ofType, run, task } = setup({
      maxActiveGroups: 2,
    });
    void run(call(1, "a"));
    void run(call(2, "b"));
    await finishAll();
    void run(call(3, "b"));
    // The timer that would evict "a" is late.
    clock.skip(TTL);
    void run(call(4, "c"));
    expect(task.started).toEqual([1, 2, 3, 4]);
    expect(ofType("group-evicted")).toMatchObject([{ group: "a" }]);
    expect(controller.snapshot().activeGroups).toBe(2);
  });

  // DGC-016
  it("removes only as many expired groups as a call needs", async () => {
    const { clock, controller, finishAll, ofType, run } = setup({
      maxActiveGroups: 3,
    });
    for (const [id, key] of ["a", "b", "c"].entries()) void run(call(id, key));
    await finishAll();
    clock.skip(TTL);
    void run(call(3, "d"));
    expect(ofType("group-evicted")).toMatchObject([{ group: "a" }]);
    await clock.advance(0);
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 1,
      evictedGroups: 3,
    });
  });

  // DGC-009: one timer callback must not hold up the event loop for long
  it("removes many expired groups in several turns", async () => {
    const source = setup();
    const { clock } = source;
    const evictedPerTurn: number[] = [];
    const { controller, finishAll, run } = setup({
      maxActiveGroups: 1_000,
      clock: {
        now: () => clock.now(),
        setTimer: (callback, delay) =>
          clock.setTimer(() => {
            const before = controller.snapshot().evictedGroups;
            callback();
            evictedPerTurn.push(controller.snapshot().evictedGroups - before);
          }, delay),
      },
    });
    for (let id = 0; id < 1_000; id++) void run(call(id, `t${id}`));
    await finishAll();
    await clock.advance(TTL);
    expect(controller.snapshot().activeGroups).toBe(0);
    expect(Math.max(...evictedPerTurn)).toBeLessThanOrEqual(256);
    expect(clock.pendingTimers).toBe(0);
  });

  // DGC-017
  it("holds when a resolver or a listener creates groups itself", () => {
    const { controller, run } = setup({
      maxActiveGroups: 2,
      configureGroup: (key) => {
        if (key.length < 5) void run(call(0, `${key}x`));
        return rate();
      },
    });
    controller.subscribe((event) => {
      if (event.type === "group-created") {
        void run(call(9, `${event.group}!`));
      }
    });
    void run(call(1));
    expect(controller.snapshot()).toMatchObject({
      activeGroups: 2,
      peakActiveGroups: 2,
    });
  });
});

describe("the limit across groups", () => {
  // DGC-018
  it("never runs more than the global limit", async () => {
    const { controller, finishAll, run, task } = setup({
      configureGroup: (key) => (key === "t0" ? perSecond(50) : rate(2)),
      globalConcurrency: 3,
    });
    const calls = Array.from({ length: 40 }, (_, id) =>
      run(call(id, `t${id % 8}`)),
    );
    expect(task.running).toBe(3);
    for (let turn = 0; turn < 14; turn++) {
      await finishAll();
      expect(controller.snapshot().inFlight).toBeLessThanOrEqual(3);
    }
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
    expect(task.peak).toBe(3);
  });

  // D-186: the longest wait goes first, whatever its group
  it("gives free slots to the calls that waited longest", async () => {
    const { finishAll, run, task } = setup({
      configureGroup: () => rate(9),
      globalConcurrency: 2,
    });
    const order = ["a", "a", "b", "c", "a", "c", "b", "d"];
    for (const [id, tenant] of order.entries()) void run(call(id, tenant));
    for (let turn = 0; turn < 4; turn++) await finishAll();
    expect(task.started).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
  });

  it("keeps that order when queued calls become eligible by time", async () => {
    const { clock, finishAll, run, task } = setup({
      configureGroup: () => perSecond(1),
      globalConcurrency: 1,
    });
    void run(call(1, "b"));
    await finishAll();
    void run(call(2, "a"));
    await finishAll();
    // Both become eligible at the same time, and the timer of "b" fires first.
    void run(call(4, "b"));
    void run(call(3, "a"), { priority: 1 });
    await clock.advance(1_000);
    expect(task.started).toEqual([1, 2, 3]);
    await finishAll();
    expect(task.started).toEqual([1, 2, 3, 4]);
  });

  it("does not let a new call overtake one that waits for a slot", async () => {
    const { controller, run, task } = setup({ globalConcurrency: 1 });
    const first = run(call(1, "a"));
    void run(call(2, "a"));
    task.succeed(1);
    await first;
    void run(call(3, "b"));
    await settle();
    expect(task.started).toEqual([1, 2]);
    expect(controller.canStartNow({ group: "c" })).toBe(false);
  });

  it("skips a group that has reached its own limit", async () => {
    const { run, task } = setup({ globalConcurrency: 2 });
    void run(call(1, "a"));
    void run(call(2, "b"));
    void run(call(3, "a"));
    void run(call(4, "c"));
    task.succeed(2);
    await settle();
    expect(task.started).toEqual([1, 2, 4]);
  });

  it("lets priority decide between groups, without starving any", async () => {
    const { finishAll, run, task } = setup({
      configureGroup: () => rate(5),
      globalConcurrency: 1,
    });
    void run(call(0, "a"));
    void run(call(1, "low"), { priority: -5 });
    for (let id = 2; id < 20; id++) {
      void run(call(id, id % 2 === 0 ? "a" : "b"), { priority: 5 });
    }
    for (let turn = 0; turn < 8; turn++) await finishAll();
    expect(task.started.slice(0, 4)).toEqual([0, 2, 3, 4]);
    expect(task.started).toContain(1);
  });

  it("gives the slot of a cancelled candidate to the next one", async () => {
    const { run, task } = setup({ globalConcurrency: 1 });
    const abort = new AbortController();
    void run(call(1, "a"));
    const leaving = run(call(2, "b"), { signal: abort.signal });
    void run(call(3, "c"));
    task.succeed(1);
    abort.abort();
    expect(await leaving).toMatchObject({ error: { stage: "queued" } });
    await settle();
    expect(task.started).toEqual([1, 3]);
  });

  it("keeps the slot until a timed-out task ends", async () => {
    const { clock, finishAll, run, task } = setup({
      configureGroup: () => ({ ...rate(), executionTimeout: milliseconds(5) }),
      globalConcurrency: 1,
    });
    const late = run(call(1, "a"));
    void run(call(2, "b"));
    await clock.advance(5);
    expect((await late).ok).toBe(false);
    expect(task.started).toEqual([1]);
    await finishAll();
    expect(task.started).toEqual([1, 2]);
  });

  it("frees the slot of a task that throws at once", async () => {
    const { controller } = setup({ globalConcurrency: 1 });
    const started: number[] = [];
    const run = controller.wrap(({ id }: Request): void => {
      started.push(id);
      throw new Error("boom");
    });
    await Promise.all([1, 2, 3, 4].map((id) => run(call(id, `t${id}`))));
    expect(started).toEqual([1, 2, 3, 4]);
  });
});

const slow = (): DynamicThroughputGroup => ({
  ...perSecond(1),
  per: seconds(10),
});
const within = (ms: number) => ({
  startDeadline: startWithin(milliseconds(ms)),
});

describe("a start deadline under the limit across groups", () => {
  // DGC-018, DGC-032
  it.each<[string, () => DynamicThroughputGroup]>([
    ["plain", slow],
    ["adaptive", () => ({ ...slow(), adaptive: manualPolicy().policy })],
  ])(
    "is refused at once if the %s group itself cannot meet it",
    async (_, configureGroup) => {
      const { controller, run, task } = setup({
        configureGroup,
        globalConcurrency: 5,
      });
      void run(call(1));
      const unreachable = { error: { type: "deadline-unreachable" } };
      expect(await run(call(2), within(9_999))).toMatchObject(unreachable);
      // When a slot is free by then is not known, so there is no estimate.
      expect(controller.estimateStart({ group: "a" }).type).toBe("unknown");
      void run(call(3));
      expect(await run(call(4), within(19_999))).toMatchObject(unreachable);
      void run(call(5), within(20_001));
      expect(controller.snapshot().queued).toBe(2);
      expect(task.started).toEqual([1]);
    },
  );

  it("is not refused if a call ahead may still leave the queue", async () => {
    const { clock, run, task } = setup({
      configureGroup: (key) => (key === "a" ? slow() : rate()),
      globalConcurrency: 1,
    });
    void run(call(1));
    task.succeed(1);
    await settle();
    void run(call(2, "b"));
    // It could start after 10 s, but "b" has the only slot until 12 s.
    const leaving = run(call(3), within(11_000));
    const last = run(call(4), within(15_000));
    await clock.advance(12_000);
    expect(await leaving).toMatchObject({ error: { type: "timed-out" } });
    task.succeed(2);
    await settle();
    expect(task.started).toEqual([1, 2, 4]);
    task.succeed(4);
    expect((await last).ok).toBe(true);
  });

  // DGC-018, DGC-032: only what is certain to go first counts against a deadline
  it("is not refused for a turn that calls which expire may bring about", async () => {
    const { clock, run, task } = setup({
      configureGroup: () => perSecond(2),
      globalConcurrency: 1,
    });
    void run(call(0));
    // It goes ahead of the last call only if enough calls start before.
    void run(call(1), { priority: 0 });
    for (let id = 2; id < 9; id++) {
      void run(call(id), { priority: 5, ...within(100) });
    }
    const last = run(call(9), { priority: 5, ...within(900) });
    await clock.advance(200);
    task.succeed(0);
    await settle();
    expect(task.started).toEqual([0, 9]);
    task.succeed(9);
    expect((await last).ok).toBe(true);
  });
});

/** A small generator, so that a failure can be repeated. */
const randomFrom = (seed: number) => {
  let state = seed;
  return (below: number): number => {
    state = (state * 1_103_515_245 + 12_345) % 2_147_483_648;
    return Math.floor((state / 2_147_483_648) * below);
  };
};

describe("random traffic under a global limit", () => {
  it.each([1, 2, 3, 4, 5, 6])(
    "keeps order, limits and every job (seed %i)",
    async (seed) => {
      const random = randomFrom(seed);
      const limits = [1, 2, 3, 5];
      const limitOf = (key: string) => limits[Number(key) % 4] ?? 0;
      const { controller, finishAll, run, task } = setup({
        configureGroup: (key) => rate(limitOf(key)),
        maxActiveGroups: 50,
        globalConcurrency: 7,
      });
      const waiting = new Map<number, string>();
      const running = new Map<string, number>();
      const overtaken: string[] = [];
      const count = (key = "") => running.get(key) ?? 0;
      controller.subscribe((event) => {
        if (event.type === "job-queued") {
          waiting.set(Number(event.jobId), event.group ?? "");
        } else if (event.type === "job-finished") {
          waiting.delete(Number(event.jobId));
        } else if (event.type === "slot-released") {
          running.set(event.group ?? "", count(event.group) - 1);
        } else if (event.type === "job-started") {
          const id = Number(event.jobId);
          waiting.delete(id);
          for (const [other, key] of waiting) {
            if (other < id && count(key) < limitOf(key)) {
              overtaken.push(`${id} overtook ${other}`);
            }
          }
          running.set(event.group ?? "", count(event.group) + 1);
          expect(count(event.group)).toBeLessThanOrEqual(
            limitOf(event.group ?? ""),
          );
        }
      });

      const calls: Promise<unknown>[] = [];
      const aborts: AbortController[] = [];
      const done = new Set<number>();
      for (let step = 0; step < 1_500; step++) {
        const what = random(10);
        if (what < 6) {
          const abort = new AbortController();
          aborts.push(abort);
          const id = calls.length;
          calls.push(
            run(call(id, String(random(20))), {
              id: String(id),
              signal: abort.signal,
            }),
          );
        } else if (what < 9) {
          const ids = [...task.contexts.keys()].filter((it) => !done.has(it));
          const id = ids[random(ids.length)];
          if (id !== undefined) {
            done.add(id);
            task.succeed(id);
          }
        } else aborts[random(aborts.length)]?.abort();
        if (random(3) === 0) await settle();
      }
      while (controller.snapshot().inFlight > 0) await finishAll();
      await Promise.all(calls);
      expect(overtaken).toEqual([]);
      expect(task.peak).toBe(7);
      const { totals } = controller.snapshot();
      expect(totals.succeeded + totals.cancelled).toBe(calls.length);
    },
  );
});
