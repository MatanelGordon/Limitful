import { describe, expect, it } from "vitest";
import {
  createRateController,
  milliseconds,
  type RateControllerOptions,
} from "../src/index.js";
import { item, ManualTask, recordEvents } from "./support/tasks.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

function setup(options: Partial<RateControllerOptions> = {}) {
  const clock = new VirtualClock(1_000);
  const controller = createRateController({
    concurrency: 1,
    clock,
    ...options,
  });
  const task = new ManualTask();
  return { clock, controller, task, run: controller.wrap(task.run) };
}

describe("events", () => {
  // OB-001: each event fires on its occurrence with its documented payload
  it("describes the life of a job", async () => {
    const { clock, controller, task } = setup();
    const run = controller.wrap(task.run, { name: "load" });
    const { events } = recordEvents(controller);
    void run(item(1), { id: "a" });
    void run(item(2), { id: "b" });
    await clock.advance(5);
    task.succeed(1);
    await settle();
    await clock.advance(7);
    task.succeed(2);
    await settle();
    const common = {
      controllerId: controller.id,
      taskName: "load",
      jobId: "b",
    };
    expect(
      events.filter(
        (it) => "jobId" in it && it.jobId === "b" && it.type.startsWith("job-"),
      ),
    ).toEqual([
      { ...common, type: "job-queued", queueDepth: 1, occurredAt: 1_000 },
      { ...common, type: "job-started", queuedForMs: 5, occurredAt: 1_005 },
      {
        ...common,
        type: "job-finished",
        outcome: "succeeded",
        durationMs: 7,
        occurredAt: 1_012,
      },
    ]);
  });

  // OB-008: every job that does not run is announced
  it("announces every job that never runs", async () => {
    const { clock, controller, run, task } = setup({
      maxQueued: 2,
      queueWaitTimeout: milliseconds(10),
    });
    const { events } = recordEvents(controller);
    const abort = new AbortController();
    void run(item(1), { id: "runs" });
    void run(item(2), { id: "aborted", signal: abort.signal });
    void run(item(3), { id: "late" });
    void run(item(4), { id: "full" });
    abort.abort();
    await clock.advance(10);
    void run(item(5), { id: "closed" });
    void controller.close({ mode: "cancel-pending" });
    task.succeed(1);
    await settle();
    const ends = events.flatMap((it) =>
      it.type === "job-finished"
        ? [[it.jobId, it.outcome]]
        : it.type === "job-rejected"
          ? [[it.jobId, it.reason]]
          : [],
    );
    expect(ends).toEqual([
      ["full", "queue-full"],
      ["aborted", "cancelled"],
      ["late", "timed-out"],
      ["closed", "cancelled"],
      ["runs", "cancelled"],
    ]);
  });

  // OB-002: nothing depends on a listener
  // OB-003: a throwing listener is reported and isolated
  it("isolates listeners that throw, and a hook that throws", async () => {
    const errors: unknown[] = [];
    const { controller, run, task } = setup({
      onListenerError: (error) => {
        errors.push(error);
        throw new Error("the hook fails too");
      },
    });
    const broken = new Error("listener");
    controller.subscribe(() => {
      throw broken;
    });
    const { types } = recordEvents(controller);
    const call = run(item(1));
    task.succeed(1);
    expect((await call).ok).toBe(true);
    await settle();
    expect(errors.length).toBe(types().length);
    expect(errors[0]).toBe(broken);
  });

  // OB-006: events cannot be changed by a listener
  it("delivers frozen events", () => {
    const { controller, run } = setup();
    const { events } = recordEvents(controller);
    void run(item(1));
    expect(events.length).toBeGreaterThan(0);
    expect(events.every((it) => Object.isFrozen(it))).toBe(true);
  });

  it("unsubscribes one subscription, also repeatedly", () => {
    const { controller, run } = setup({ concurrency: 5 });
    const seen: string[] = [];
    const listener = () => seen.push("x");
    const stop = controller.subscribe(listener);
    controller.subscribe(listener);
    void run(item(1));
    const both = seen.length;
    stop();
    stop();
    void run(item(2));
    expect(seen.length).toBe(both * 1.5);
  });

  it("commits state before it tells listeners, in order", async () => {
    const { controller, run, task } = setup();
    const depths: number[] = [];
    controller.subscribe((event) => {
      if (event.type === "job-queued") {
        depths.push(controller.snapshot().queued);
      }
    });
    void run(item(1));
    void run(item(2));
    expect(depths).toEqual([1]);
    task.succeed(1);
    await settle();
  });

  // TC-020's rule for every controller: listeners may call back in
  it("lets a listener submit and cancel", async () => {
    const { controller, run, task } = setup({ concurrency: 1 });
    const abort = new AbortController();
    let once = true;
    const order: string[] = [];
    controller.subscribe((event) => {
      order.push(event.type);
      if (event.type !== "job-started" || !once) return;
      once = false;
      void run(item(2));
      abort.abort();
    });
    const first = run(item(1), { signal: abort.signal });
    expect(await first).toMatchObject({ error: { stage: "executing" } });
    await settle();
    // The task was cancelled before it was called, so only the second one ran.
    expect(task.started).toEqual([2]);
    expect(order.slice(0, 3)).toEqual([
      "job-started",
      "slot-acquired",
      "job-queued",
    ]);
  });

  // A timer that expires jobs must finish its state change before listeners run
  it("never calls a listener in the middle of a state change", async () => {
    const { clock, controller, run } = setup({
      queueWaitTimeout: milliseconds(10),
    });
    const shared = controller.wrap(new ManualTask().run, {
      shareJobBy: () => "k",
    });
    void run(item(1));
    void run(item(2));
    void shared(item(3));
    const queuedWhenTold: number[] = [];
    controller.subscribe((event) => {
      if (event.type === "job-finished") {
        queuedWhenTold.push(controller.snapshot().queued);
      }
    });
    await clock.advance(10);
    expect(queuedWhenTold).toEqual([0, 0]);
  });
});
