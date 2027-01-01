import { describe, expect, it } from "vitest";
import {
  createRateController,
  milliseconds,
  type RateControllerOptions,
} from "../src/index.js";
import { item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setup(options: Partial<RateControllerOptions> = {}) {
  const clock = new VirtualClock();
  const controller = createRateController({
    concurrency: 1,
    clock,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, task, run: controller.wrap(task.run) };
}

const isSettled = async (promise: Promise<unknown>): Promise<boolean> => {
  let settled = false;
  void promise.then(() => (settled = true));
  await settle();
  return settled;
};

describe("closing", () => {
  // LC-001: draining finishes everything already queued, then resolves
  // LC-004, QA-016: new calls are refused at once
  it("drains by default", async () => {
    const { controller, run, task } = setup();
    const calls = [run(item(1)), run(item(2))];
    const closed = controller.close();
    expect(await run(item(3))).toMatchObject({
      error: { type: "controller-closed" },
    });
    expect(controller.snapshot().state).toBe("draining");
    task.succeed(1);
    await settle();
    expect(task.contexts.get(2)?.signal.aborted).toBe(false);
    expect(await isSettled(closed)).toBe(false);
    task.succeed(2);
    expect(await closed.orThrow()).toBeUndefined();
    expect((await Promise.all(calls)).every((it) => it.ok)).toBe(true);
    expect(controller.snapshot().state).toBe("closed");
  });

  // LC-002: cancel-pending cancels what is queued
  // LC-003 and LC-006 as changed by D-248: with a grace period, running work may finish
  it("cancels queued work and lets running work finish within the grace period", async () => {
    const { clock, controller, run, task } = setup({
      gracefulShutdownPeriod: milliseconds(100),
    });
    const running = run(item(1));
    const queued = run(item(2));
    const closed = controller.close({ mode: "cancel-pending" });
    expect(await queued).toMatchObject({
      error: { type: "cancelled", stage: "queued", reason: "shutdown" },
    });
    await clock.advance(99);
    expect(task.contexts.get(1)?.signal.aborted).toBe(false);
    task.succeed(1);
    expect((await running).ok).toBe(true);
    await closed.orThrow();
    expect(task.started).toEqual([1]);
    expect(clock.pendingTimers).toBe(0);
  });

  // D-248: after the grace period running work is aborted, and its slot is still
  // held until it ends
  it("aborts running work when the grace period ends", async () => {
    const { clock, controller, run, task } = setup({
      gracefulShutdownPeriod: milliseconds(100),
    });
    const running = run(item(1));
    const closed = controller.close({ mode: "cancel-pending" });
    await clock.advance(100);
    expect(await running).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "shutdown" },
    });
    expect(task.contexts.get(1)?.signal.aborted).toBe(true);
    expect(controller.snapshot().inFlight).toBe(1);
    expect(await isSettled(closed)).toBe(false);
    task.fail(1, new Error("aborted"));
    await closed.orThrow();
  });

  // D-248: without a grace period cancel-pending aborts running work at once
  it("aborts running work at once without a grace period", async () => {
    const { controller, run, task } = setup();
    const running = run(item(1));
    const closed = controller.close({ mode: "cancel-pending" });
    expect(await running).toMatchObject({
      error: { type: "cancelled", stage: "executing", reason: "shutdown" },
    });
    expect(task.contexts.get(1)?.signal.aborted).toBe(true);
    task.succeed(1);
    await closed.orThrow();
  });

  // D-248: a drain that exceeds its grace period gives up on the rest
  it("gives up on a drain when the grace period ends", async () => {
    const { clock, controller, run, task } = setup({
      gracefulShutdownPeriod: milliseconds(100),
    });
    const calls = [run(item(1)), run(item(2))];
    const closed = controller.close({ mode: "drain" });
    await clock.advance(100);
    expect((await Promise.all(calls)).map((it) => it.ok)).toEqual([
      false,
      false,
    ]);
    expect(controller.snapshot().state).toBe("cancelling");
    task.succeed(1);
    await closed.orThrow();
    expect(task.started).toEqual([1]);
  });

  // LC-010: a drain can escalate to cancel-pending
  // LC-011: a later drain restores nothing
  it("escalates a drain, but never the reverse", async () => {
    const { controller, run, task } = setup({
      gracefulShutdownPeriod: milliseconds(100),
    });
    const { types } = recordEvents(controller);
    const running = run(item(1));
    const queued = run(item(2));
    const first = controller.close({ mode: "drain" });
    const second = controller.close({ mode: "cancel-pending" });
    expect(await queued).toMatchObject({
      error: { type: "cancelled", reason: "shutdown" },
    });
    const third = controller.close({ mode: "drain" });
    task.succeed(1);
    expect((await running).ok).toBe(true);
    await Promise.all([first.orThrow(), second.orThrow(), third.orThrow()]);
    expect(task.started).toEqual([1]);
    expect(
      types().filter((it) => it === "controller-state-changed").length,
    ).toBe(3);
  });

  it("cancels callers that wait for room when a drain starts", async () => {
    const { controller, run, task } = setup({
      maxQueued: 1,
      overflow: { type: "wait", maxWaiting: 1 },
    });
    void run(item(1));
    void run(item(2));
    const waiting = run(item(3));
    const closed = controller.close();
    expect(await waiting).toMatchObject({
      error: { type: "cancelled", stage: "pre-admission", reason: "shutdown" },
    });
    task.succeed(1);
    await settle();
    task.succeed(2);
    await closed.orThrow();
  });

  it("closes an idle controller at once, and again without effect", async () => {
    const { clock, controller } = setup();
    const { types } = recordEvents(controller);
    await controller.close().orThrow();
    await controller.close({ mode: "cancel-pending" }).orThrow();
    expect(types()).toEqual([
      "controller-state-changed",
      "controller-state-changed",
    ]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("stops waiting when the close signal aborts, without undoing the close", async () => {
    const { controller, run, task } = setup();
    void run(item(1));
    const abort = new AbortController();
    const closed = controller.close({ signal: abort.signal });
    abort.abort();
    expect(await closed).toMatchObject({
      ok: false,
      error: { type: "close-cancelled" },
    });
    expect(controller.snapshot().state).toBe("draining");
    expect(
      await controller.close({ signal: AbortSignal.abort() }),
    ).toMatchObject({ error: { type: "close-cancelled" } });
    task.succeed(1);
    await controller.close().orThrow();
  });

  it("rejects an unknown close mode", () => {
    const { controller } = setup();
    expect(() => controller.close({ mode: "now" as never })).toThrow(
      /close mode/,
    );
    expect(controller.snapshot().state).toBe("running");
  });

  it("finishes the shutdown even if a listener calls back into the controller", async () => {
    const { controller, run, task } = setup({ concurrency: 1 });
    const late: Promise<unknown>[] = [];
    controller.subscribe((event) => {
      if (event.type !== "job-finished") return;
      late.push(run(item(9)), controller.close({ mode: "cancel-pending" }));
    });
    const calls = [1, 2, 3].map((id) => run(item(id)));
    const closed = controller.close({ mode: "cancel-pending" });
    task.succeed(1);
    await closed.orThrow();
    await Promise.all([...calls, ...late]);
    expect(task.started).toEqual([1]);
    expect(controller.snapshot()).toMatchObject({ state: "closed", queued: 0 });
  });
});
