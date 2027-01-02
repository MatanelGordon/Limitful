import { describe, expect, it } from "vitest";
import {
  type ConcurrencyCallOptions,
  type Controller,
  type ControllerEvent,
  type ControllerSnapshot,
  milliseconds,
  type OwnerOptions,
  type QueueOptions,
  startWithin,
} from "../../src/index.js";
import { item, type Item, ManualTask, recordEvents } from "./tasks.js";
import { settle, VirtualClock } from "./virtual-clock.js";

/** The parts of a controller that every kind shares. */
export type Subject = Controller<
  ControllerSnapshot,
  Readonly<{ type: string }>,
  ConcurrencyCallOptions,
  Item
>;

/** Each controller adds events of its own. The contract looks at the common ones. */
const recordCommon = (controller: Subject) =>
  recordEvents(
    controller as unknown as Readonly<{
      subscribe(listener: (event: ControllerEvent) => void): () => void;
    }>,
  );

/** A controller that starts one call at once and holds back the rest. */
export type Saturable = Readonly<{
  controller: Subject;
  /** Makes room for exactly one more start. */
  next: (task: ManualTask) => Promise<void>;
}>;

export type CreateSaturable = (
  options: QueueOptions & OwnerOptions & Readonly<{ clock: VirtualClock }>,
) => Saturable;

/**
 * The behavior that must not depend on which limit holds work back: the QA, LC
 * and JO cases of docs/testing.md that every controller shares (D-110, D-120).
 */
export function describeControllerContract(
  name: string,
  create: CreateSaturable,
): void {
  const setup = (options: QueueOptions & OwnerOptions = {}) => {
    const clock = new VirtualClock();
    const { controller, next } = create({ ...options, clock });
    const task = new ManualTask();
    const run = controller.wrap(task.run);
    return { clock, controller, next: () => next(task), run, task };
  };

  describe(`${name}: shared contract`, () => {
    // QA-001, QA-002, QA-003, QA-010, QA-011, QA-012
    it("queues up to the bound, then rejects the newcomer", async () => {
      const { controller, next, run, task } = setup({ maxQueued: 2 });
      const kept = [1, 2, 3].map((id) => run(item(id)));
      expect(await run(item(4))).toMatchObject({
        error: { type: "queue-full" },
      });
      expect(controller.snapshot().queued).toBe(2);
      await next();
      await next();
      task.succeedAll();
      expect((await Promise.all(kept)).every((it) => it.ok)).toBe(true);
      expect(task.started).toEqual([1, 2, 3]);
    });

    // QA-004, QA-005
    it("lets a bounded number of callers wait for room", async () => {
      const { next, run, task } = setup({
        maxQueued: 1,
        overflow: { type: "wait", maxWaiting: 1 },
      });
      const calls = [1, 2, 3].map((id) => run(item(id)));
      expect(await run(item(4))).toMatchObject({
        error: { type: "waiting-room-full" },
      });
      await next();
      await next();
      task.succeedAll();
      expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
    });

    // QA-007, QA-013
    it("removes a caller that stops waiting for room", async () => {
      const { clock, controller, next, run, task } = setup({
        maxQueued: 1,
        overflow: {
          type: "wait",
          maxWaiting: 5,
          preAdmissionTimeout: milliseconds(10),
        },
      });
      const abort = new AbortController();
      void run(item(1));
      void run(item(2));
      const cancelled = run(item(3), { signal: abort.signal });
      const late = run(item(4));
      abort.abort();
      expect(await cancelled).toMatchObject({
        error: { type: "cancelled", stage: "pre-admission" },
      });
      await clock.advance(10);
      expect(await late).toMatchObject({
        error: { type: "timed-out", stage: "pre-admission" },
      });
      expect(controller.snapshot().waitingForQueue).toBe(0);
      await next();
      expect(task.started).toEqual([1, 2]);
    });

    // QA-008, QA-009, QA-015, JO-012, JO-020
    it("never starts a queued job that was cancelled or expired", async () => {
      const { clock, next, run, task } = setup({
        queueWaitTimeout: milliseconds(20),
        executionTimeout: milliseconds(1),
      });
      const abort = new AbortController();
      void run(item(1));
      const cancelled = run(item(2), { signal: abort.signal, priority: 5 });
      const expired = run(item(3));
      const missed = run(item(4), {
        startDeadline: startWithin(milliseconds(10)),
      });
      abort.abort();
      expect(await cancelled).toMatchObject({
        error: { type: "cancelled", stage: "queued" },
      });
      await clock.advance(10);
      const deadline = await missed;
      expect(deadline.ok ? undefined : deadline.error.type).toMatch(
        /timed-out|deadline-unreachable/,
      );
      await clock.advance(10);
      expect(await expired).toMatchObject({
        error: { type: "timed-out", stage: "queue-wait" },
      });
      await next();
      expect(task.started).toEqual([1]);
    });

    // QA-014, QA-021 as changed by D-248
    it("aborts running work on a timeout and on a caller's cancellation", async () => {
      const { clock, run, task } = setup({
        executionTimeout: milliseconds(10),
      });
      const late = run(item(1));
      await clock.advance(10);
      expect(await late).toMatchObject({
        error: { type: "timed-out", stage: "execution" },
      });
      expect(task.contexts.get(1)?.signal.aborted).toBe(true);

      const second = setup();
      const abort = new AbortController();
      const call = second.run(item(1), { signal: abort.signal });
      abort.abort();
      expect(await call).toMatchObject({
        error: { type: "cancelled", stage: "executing" },
      });
      expect(second.task.contexts.get(1)?.signal.aborted).toBe(true);
    });

    // QA-022, QA-023
    it("queues 1,024 calls and never times out running work by default", async () => {
      const { controller, run, task } = setup();
      const first = run(item(1));
      for (let id = 2; id <= 1_025; id++) void run(item(id));
      expect(controller.snapshot().queued).toBe(1_024);
      expect(await run(item(0))).toMatchObject({
        error: { type: "queue-full" },
      });
      expect(task.contexts.get(1)?.signal.aborted).toBe(false);
      task.succeed(1);
      expect((await first).ok).toBe(true);
    });

    // LC-001, LC-004, QA-016
    it("drains queued work and refuses new calls", async () => {
      const { controller, next, run, task } = setup();
      const calls = [run(item(1)), run(item(2))];
      const closed = controller.close();
      expect(await run(item(3))).toMatchObject({
        error: { type: "controller-closed" },
      });
      await next();
      task.succeedAll();
      await closed.orThrow();
      expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
      expect(controller.snapshot()).toMatchObject({
        state: "closed",
        inFlight: 0,
        queued: 0,
      });
    });

    // LC-002, LC-003, LC-010, LC-011
    it("cancels queued work when a drain escalates", async () => {
      const { clock, controller, run, task } = setup({
        gracefulShutdownPeriod: milliseconds(50),
      });
      const running = run(item(1));
      const queued = run(item(2));
      const closes = [
        controller.close({ mode: "drain" }),
        controller.close({ mode: "cancel-pending" }),
        controller.close({ mode: "drain" }),
      ];
      expect(await queued).toMatchObject({
        error: { type: "cancelled", stage: "queued", reason: "shutdown" },
      });
      await settle();
      task.succeed(1);
      expect((await running).ok).toBe(true);
      for (const closed of closes) await closed.orThrow();
      expect(task.started).toEqual([1]);
      expect(clock.pendingTimers).toBe(0);
    });

    // JO-003, JO-004
    it("labels jobs with the caller's id, or a generated one", async () => {
      const { controller, run } = setup();
      const { events } = recordCommon(controller);
      void run(item(1), { id: "mine" });
      void run(item(2));
      const ids = events.flatMap((it) => ("jobId" in it ? [it.jobId] : []));
      expect(ids[0]).toBe("mine");
      expect(ids.at(-1)).toMatch(/^job-/);
    });

    // JO-009, JO-010
    it("starts higher priorities first, in order within one", async () => {
      const { next, run, task } = setup();
      void run(item(1));
      void run(item(2));
      void run(item(3), { priority: 1 });
      void run(item(4), { priority: 1 });
      for (let turn = 0; turn < 3; turn++) await next();
      expect(task.started).toEqual([1, 3, 4, 2]);
    });

    // JO-011
    it("does not starve a low priority", async () => {
      const { next, run, task } = setup();
      void run(item(1));
      void run(item(2), { priority: -5 });
      for (let id = 3; id < 20; id++) void run(item(id), { priority: 5 });
      for (let turn = 0; turn < 8; turn++) await next();
      expect(task.started).toContain(2);
    });

    // JO-013, JO-014, JO-015, JO-027, JO-028
    it("answers queries without reserving or changing anything", async () => {
      const { controller, run } = setup();
      const idle = controller.snapshot();
      expect(controller.canStartNow()).toBe(true);
      expect(controller.estimateStart()).toEqual({ type: "now" });
      expect(controller.canStartNow()).toBe(true);
      expect(controller.snapshot()).toEqual(idle);
      void run(item(1));
      void run(item(2));
      expect(controller.canStartNow()).toBe(false);
      expect(controller.snapshot()).toMatchObject({
        inFlight: 1,
        queued: 1,
        waitingForQueue: 0,
      });
    });

    // JO-005
    it("reads the options of a call once", async () => {
      const { next, run } = setup();
      let reads = 0;
      void run(item(1));
      void run(item(2), {
        get priority() {
          reads++;
          return 1;
        },
      });
      await next();
      expect(reads).toBe(1);
    });

    // JO-021, JO-022
    it("ends every submitted job exactly once", async () => {
      const { controller, next, run, task } = setup({ maxQueued: 2 });
      const { events } = recordCommon(controller);
      const calls = [1, 2, 3, 4, 5].map((id) =>
        run(item(id), { id: `job-${id}` }),
      );
      task.fail(1, new Error("boom"));
      await next();
      await next();
      task.succeedAll();
      await Promise.all(calls);
      const ends = events.flatMap((it) =>
        it.type === "job-finished" || it.type === "job-rejected"
          ? [it.jobId]
          : [],
      );
      expect(ends.sort()).toEqual([
        "job-1",
        "job-2",
        "job-3",
        "job-4",
        "job-5",
      ]);
    });

    // JO-029, JO-030
    it("refuses a duplicate of a queued job", async () => {
      const { controller, task } = setup();
      const run = controller.wrap(task.run, {
        deduplicateBy: ({ id }) => String(id % 10),
      });
      void run(item(1));
      void run(item(2));
      expect(await run(item(12), { id: "other" })).toMatchObject({
        error: { type: "already-queued", jobId: "other", key: "2" },
      });
    });

    // JO-031, JO-032, JO-033, JO-034, JO-036
    it("shares one job between calls with the same key", async () => {
      const { controller, next, task } = setup();
      const run = controller.wrap(task.run, {
        shareJobBy: ({ id }) => String(id),
      });
      const { types } = recordCommon(controller);
      const abort = new AbortController();
      void run(item(1));
      const leaving = run(item(2), { signal: abort.signal });
      const staying = run(item(2));
      expect(controller.snapshot().queued).toBe(1);
      abort.abort();
      expect(await leaving).toMatchObject({ error: { type: "cancelled" } });
      await next();
      task.succeed(2);
      expect(await staying.orThrow()).toBe("done 2");
      expect(types().filter((it) => it === "call-coalesced")).toHaveLength(1);
      void run(item(2));
      expect(controller.snapshot().totals.accepted).toBe(3);
    });
  });
}
