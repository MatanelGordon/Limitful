import { describe, expect, it } from "vitest";
import {
  type Clock,
  type DynamicGroupControllerOptions,
  type DynamicGroupEvent,
  milliseconds,
} from "../src/index.js";
import { manualPolicy } from "./support/adaptive.js";
import {
  call,
  rate,
  type Request,
  setup,
  TTL,
} from "./support/dynamic-groups.js";
import { ScriptedScope } from "./support/scripted-scope.js";
import { collectUncaught } from "./support/uncaught.js";
import { settle, VirtualClock } from "./support/virtual-clock.js";

const named = (event: DynamicGroupEvent): string =>
  "group" in event ? `${event.type}:${event.group}` : event.type;

const groupsOfRefusals = (events: readonly DynamicGroupEvent[]) =>
  events.flatMap((it) =>
    it.type === "job-rejected" ? [[it.reason, it.group]] : [],
  );

type Run = (request: Request) => PromiseLike<unknown>;

/** The clock of the group "broken" throws once in its first task, after `beforehand`. */
function setupBroken(beforehand: (run: Run) => void = () => {}) {
  const own = new VirtualClock();
  let isBroken = false;
  const broken: Clock = {
    now: () => {
      if (!isBroken) return own.now();
      isBroken = false;
      throw new Error("no time");
    },
    setTimer: (callback, delay) => own.setTimer(callback, delay),
  };
  const { controller } = setup({
    groupBy: ({ tenant }) => (tenant === "nobody" ? (5 as never) : tenant),
    configureGroup: (key) =>
      key === "broken" ? { ...rate(), clock: broken } : rate(),
  });
  const started: string[] = [];
  const run = controller.wrap(({ tenant }: Request): void => {
    started.push(tenant);
    if (tenant !== "broken") return;
    beforehand(run);
    isBroken = true;
    throw new Error("boom");
  });
  return { controller, run, started };
}

describe("the order of events", () => {
  // DGC-021
  it.each<[string, DynamicGroupControllerOptions<Request>["configureGroup"]]>([
    ["plain", () => rate()],
    ["adaptive", () => ({ ...rate(), adaptive: manualPolicy().policy })],
    [
      "synchronized",
      () => ({ ...rate(), synchronization: new ScriptedScope() }),
    ],
  ])(
    "is that of the changes when a listener calls another %s group",
    async (_, configureGroup) => {
      const { controller, events, finishAll, run } = setup({ configureGroup });
      controller.subscribe((event) => {
        if (event.type === "group-created" && event.group === "a") {
          void run(call(2, "b"));
        }
      });
      void run(call(1));
      await finishAll();
      await finishAll();
      const seen = events.map(named);
      for (const key of ["a", "b"]) {
        const own = seen.filter((it) => it.endsWith(`:${key}`));
        expect(own[0]).toBe(`group-created:${key}`);
        expect(own).toContain(`job-finished:${key}`);
      }
    },
  );

  // DGC-013, DGC-016, DGC-021: here the timer that evicts "a" is late
  it("ends a group before the one that takes its place begins", async () => {
    const { clock, controller, events, finishAll, run } = setup({
      maxActiveGroups: 1,
      groupBy: ({ tenant }) => (tenant === "nobody" ? (5 as never) : tenant),
    });
    void run(call(1));
    await finishAll();
    clock.skip(TTL);
    const from = events.length;
    controller.subscribe((event) => {
      if (event.type === "job-rejected") void run(call(3, "b"));
    });
    void run(call(2, "nobody"));
    expect(events.slice(from).map(named)).toEqual([
      "job-rejected",
      "group-evicted:a",
      "group-created:b",
      "job-started:b",
      "slot-acquired:b",
    ]);
  });

  // DGC-012, DGC-021
  it("ends a group before a new one with its key begins", async () => {
    const scope = new ScriptedScope();
    const { onChange } = scope;
    scope.onChange = (listener) => {
      const stop = onChange.call(scope, listener);
      return () => {
        stop();
        throw new Error("still busy");
      };
    };
    const asked: string[] = [];
    const { claim, forgetRule } = scope;
    scope.claim = (request, options) => {
      asked.push(`claim ${request.identity.controllerId}`);
      return claim(request, options);
    };
    scope.forgetRule = (claimant) => {
      asked.push(`forget ${claimant}`);
      forgetRule(claimant);
    };
    const { clock, controller, events, finishAll, run } = setup({
      configureGroup: () => ({ ...rate(), synchronization: scope }),
    });
    void run(call(1));
    await finishAll();
    const from = events.length;
    const stop = controller.subscribe((event) => {
      if (event.type !== "synchronization-failed") return;
      stop();
      void run(call(2));
    });
    await clock.advance(TTL);
    expect(events.slice(from, from + 4).map(named)).toEqual([
      "group-evicted:a",
      "synchronization-failed:a",
      "group-created:a",
      "job-queued:a",
    ]);
    // SP-015: the scope hears of both in the same order.
    expect(asked).toEqual([
      `claim ${controller.id}/1`,
      `forget ${controller.id}/1`,
      `claim ${controller.id}/2`,
    ]);
  });

  // INV-15: a failing task, or here a clock, is isolated to itself
  describe("keeps the work of other groups when the clock of one throws", () => {
    it("while the caller is still in its call", async () => {
      // "b" is still to start when the clock throws.
      const { run, started } = setupBroken((it) => void it(call(2, "b")));
      expect(() => void run(call(1, "broken"))).toThrow("no time");
      await settle();
      expect(started).toEqual(["broken", "b"]);
    });

    it("after the caller has left, as an uncaught exception", async () => {
      const { controller, run, started } = setupBroken();
      controller.subscribe((event) => {
        if (event.type !== "job-rejected") return;
        // Both tasks run once all listeners are done.
        void run(call(2, "broken"));
        void run(call(3, "b"));
      });
      const uncaught = collectUncaught();
      try {
        void run(call(1, "nobody"));
        await settle();
      } finally {
        uncaught.stop();
      }
      expect(uncaught.errors).toEqual([new Error("no time")]);
      expect(started).toEqual(["broken", "b"]);
    });
  });
});

describe("closing from a listener", () => {
  // DGC-022, DGC-023
  it("leaves no timer behind when the close is escalated at once", async () => {
    const { clock, controller, finishAll, ofType, run } = setup({
      gracefulShutdownPeriod: milliseconds(500),
    });
    controller.subscribe((event) => {
      if (
        event.type === "controller-state-changed" &&
        event.to === "draining"
      ) {
        void controller.close({ mode: "cancel-pending" });
      }
    });
    void run(call(1));
    void run(call(2));
    const closed = controller.close();
    await finishAll();
    await finishAll();
    await closed.orThrow();
    expect(ofType("controller-state-changed").map((it) => it.to)).toEqual([
      "draining",
      "cancelling",
      "closed",
    ]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("leaves none behind when no group has work", async () => {
    const { clock, controller, finishAll, run } = setup({
      gracefulShutdownPeriod: milliseconds(500),
    });
    void run(call(1));
    await finishAll();
    controller.subscribe((event) => {
      if (event.type === "controller-state-changed") {
        void controller.close({ mode: "cancel-pending" });
      }
    });
    await controller.close().orThrow();
    expect(clock.pendingTimers).toBe(0);
  });
});

describe("the group of a call that never reached a queue", () => {
  // DGC-021
  it("is named in every refusal that knows it", async () => {
    const { events, run } = setup({
      maxActiveGroups: 1,
      configureGroup: [
        { key: "a", config: rate() },
        { key: "b", config: rate() },
      ],
    });
    void run(call(1));
    await run(call(2), { cost: 2 });
    await run(call(3, "b"));
    await run(call(4, "c"));
    expect(groupsOfRefusals(events)).toEqual([
      ["invalid-call-options", "a"],
      ["group-capacity-reached", "b"],
      ["unmatched-group", "c"],
    ]);

    const failing = setup({ configureGroup: () => rate(0) });
    await failing.run(call(1));
    expect(groupsOfRefusals(failing.events)).toEqual([
      ["group-resolution-failed", "a"],
    ]);
  });

  // DGC-005
  it.each(["caller", "shutdown"] as const)(
    "is named for map items that end by %s, with one look at each",
    async (reason) => {
      const selected: number[] = [];
      const { controller, events, run } = setup({
        groupBy: ({ id, tenant }) => {
          selected.push(id);
          if (id === 39) throw new Error("boom");
          return tenant;
        },
      });
      const abort = new AbortController();
      const results = run.map(
        Array.from({ length: 40 }, (_, id) => call(id, `t${id % 2}`)),
        { signal: abort.signal },
      );
      if (reason === "caller") abort.abort();
      else void controller.close({ mode: "cancel-pending" });
      for (const result of await Promise.all(results)) {
        expect(result).toMatchObject({ error: { type: "cancelled", reason } });
      }
      const finished = events.filter((it) => it.type === "job-finished");
      expect(finished).toHaveLength(40);
      expect(finished.filter((it) => it.group === undefined)).toHaveLength(1);
      expect(selected).toEqual(Array.from({ length: 40 }, (_, id) => id));
    },
  );
});
