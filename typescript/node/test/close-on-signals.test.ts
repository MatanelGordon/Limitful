import process from "node:process";
import {
  createAsyncAccumulator,
  createDeferredRetryQueue,
  createInMemorySynchronization,
  createProbe,
  createProbeScheduler,
  createRateController,
  milliseconds,
  type RateController,
  seconds,
} from "limitful";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  type Closable,
  closeOnSignals,
  type CloseOnSignalsOptions,
  type CloseOnSignalsResources,
  type ShutdownError,
} from "../src/index.js";
import { fakeProcess } from "./support/fake-process.js";

type Mode = "drain" | "cancel-pending";

/** Records each request to close it, and closes when the test says so. */
function fakeResource(name: string, log: string[], closesOn: Mode[] = []) {
  let finish!: (result: Awaited<ReturnType<Closable["close"]>>) => void;
  const closed = new Promise<Awaited<ReturnType<Closable["close"]>>>(
    (resolve) => (finish = resolve),
  );
  const succeed = () => finish({ ok: true, value: undefined });
  return {
    close: ({ mode }: { mode?: Mode | undefined } = {}) => {
      log.push(`${name}: ${mode}`);
      if (mode !== undefined && closesOn.includes(mode)) succeed();
      return closed;
    },
    succeed,
    fail: (error: object) => finish({ ok: false, error }),
  };
}

const fakeProvider = (name: string, log: string[], closesOn?: Mode[]) => ({
  ...fakeResource(name, log, closesOn),
  scope: () => ({}),
});

let host: ReturnType<typeof fakeProcess>;
let clock: VirtualClock;
let log: string[];
let errors: ShutdownError[];

beforeEach(() => {
  host = fakeProcess();
  clock = new VirtualClock();
  log = [];
  errors = [];
});
afterEach(() => host.restore());

const install = (
  resources: CloseOnSignalsResources,
  options: Partial<CloseOnSignalsOptions> = {},
) =>
  closeOnSignals(resources, {
    gracePeriod: seconds(20),
    onError: (error) => errors.push(error),
    clock,
    ...options,
  });

/** A Ctrl+C that is late enough to be another press. */
const pressAgain = async () => {
  await clock.advance(500);
  host.send("SIGINT");
  await settle();
};

describe("SIGTERM", () => {
  // LC-012: SIGTERM drains, and the process then ends
  it("drains and ends the process with the status of the signal", async () => {
    const controller = fakeResource("controller", log);
    install([controller]);
    host.send("SIGTERM");
    await settle();
    expect(log).toEqual(["controller: drain"]);
    expect(host.exit).not.toHaveBeenCalled();
    controller.succeed();
    await settle();
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
    expect(clock.pendingTimers).toBe(0);
    expect(errors).toEqual([]);
  });

  // LC-012: the grace period ends in cancel-pending
  it("cancels what is left when the grace period ends", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGTERM");
    await clock.advance(19_999);
    expect(log).toEqual(["controller: drain"]);
    await clock.advance(1);
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  // LC-012: work may wait for something that does not hold the process itself
  it("holds the process for the whole grace period", async () => {
    const timers: unknown[] = [];
    install([fakeResource("controller", log)], {
      clock: {
        now: () => clock.now(),
        setTimer: (callback, delay, options) => {
          timers.push([delay, options?.background ?? false]);
          return clock.setTimer(callback, delay);
        },
      },
    });
    host.send("SIGTERM");
    await settle();
    expect(timers).toEqual([[20_000, false]]);
  });

  it("keeps the first grace period when it arrives again", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGTERM");
    await clock.advance(15_000);
    host.send("SIGTERM");
    await settle();
    expect(log).toEqual(["controller: drain"]);
    await clock.advance(5_000);
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
  });
});

describe("SIGINT", () => {
  // LC-012: SIGINT drains for as long as it takes, a second one is cancel-pending
  it("drains, and cancels on the second press", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGINT");
    await clock.advance(3_600_000);
    expect(log).toEqual(["controller: drain"]);
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  // LC-012: npm sends its child the SIGINT that the terminal has sent it already
  it("takes signals within 500 ms for one press", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGINT");
    host.send("SIGINT");
    await clock.advance(499);
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["controller: drain"]);
    await clock.advance(1);
    host.send("SIGINT");
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("does not skip cleanup when the press that began the end comes twice", async () => {
    let finishCleanup!: () => void;
    install([fakeResource("controller", log, ["drain"])], {
      cleanup: () => new Promise<void>((resolve) => (finishCleanup = resolve)),
    });
    host.send("SIGINT");
    await settle();
    host.send("SIGINT");
    await settle();
    expect(host.exit).not.toHaveBeenCalled();
    finishCleanup();
    await settle();
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("gets a grace period from a later SIGTERM, and keeps its status", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGINT");
    await clock.advance(60_000);
    host.send("SIGTERM");
    await clock.advance(19_999);
    expect(log).toEqual(["controller: drain"]);
    await clock.advance(1);
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("asks for a drain during a SIGTERM drain, so that only the second cancels", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGTERM");
    host.send("SIGINT");
    await clock.advance(500);
    expect(log).toEqual(["controller: drain"]);
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("ends at once on the third press", async () => {
    install([fakeResource("controller", log)], {
      cleanup: () => log.push("cleanup"),
    });
    host.send("SIGINT");
    await pressAgain();
    host.send("SIGTERM");
    await settle();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).not.toHaveBeenCalled();
    await pressAgain();
    expect(log).toHaveLength(2);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("ends at once when cleanup has begun, and keeps the first status", async () => {
    install([fakeResource("controller", log, ["drain"])], {
      cleanup: () => new Promise(() => {}),
      forceExitAfter: seconds(300),
    });
    host.send("SIGTERM");
    await settle();
    host.send("SIGTERM");
    await settle();
    expect(host.exit).not.toHaveBeenCalled();
    host.send("SIGINT");
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
    await clock.advance(300_000);
    expect(host.exit).toHaveBeenCalledOnce();
  });

  it("cancels a drain that nothing could finish any more", async () => {
    install([fakeResource("controller", log, ["cancel-pending"])]);
    host.send("SIGINT");
    await settle();
    host.runOutOfWork();
    await settle();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });
});

describe("the order of closing", () => {
  it("refuses calls at once to a controller that nothing else uses", async () => {
    const emailLimit = createRateController({ concurrency: 1, clock });
    const paymentLimit = createRateController({ concurrency: 1, clock });
    const emails = createAsyncAccumulator(
      async (items: readonly { id: number }[]) => {
        await new Promise<void>((resolve) => clock.setTimer(resolve, 5_000));
        return items.map(({ id }) => ({ ok: true, value: id }) as const);
      },
      {
        maxBatchSize: 1,
        accumulationInterval: milliseconds(50),
        controller: emailLimit,
        clock,
      },
    );
    // The list of the README.
    install([[emails, paymentLimit], emailLimit]);
    const calls = [1, 2].map((id) => emails.submit({ id }));
    await settle();
    host.send("SIGTERM");
    await settle();
    expect(paymentLimit.snapshot().state).toBe("closed");
    await clock.advance(10_000);
    expect((await Promise.all(calls)).map((it) => it.ok)).toEqual([true, true]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("closes each resource when the one before it has closed", async () => {
    const first = fakeResource("accumulator", log);
    const second = fakeResource("controller", log, ["drain"]);
    const provider = fakeProvider("provider", log, ["drain"]);
    install([first, second, provider], { cleanup: () => log.push("cleanup") });
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["accumulator: drain"]);
    first.succeed();
    await settle();
    expect(log).toEqual([
      "accumulator: drain",
      "controller: drain",
      "provider: drain",
      "cleanup",
    ]);
  });

  it("cancels everything together, but a provider still waits for the work", async () => {
    const first = fakeResource("accumulator", log);
    const second = fakeResource("controller", log);
    const provider = fakeProvider("provider", log, ["cancel-pending"]);
    install([first, second, provider]);
    host.send("SIGINT");
    await pressAgain();
    expect(log).toEqual([
      "accumulator: drain",
      "accumulator: cancel-pending",
      "controller: cancel-pending",
    ]);
    first.succeed();
    await settle();
    expect(log).toHaveLength(3);
    second.succeed();
    await settle();
    expect(log[3]).toBe("provider: cancel-pending");
    expect(host.exit).toHaveBeenCalledOnce();
  });

  it("closes an inner list together, and what follows it after all of them", async () => {
    const [emails, first, second, last] = [
      fakeResource("emails", log, ["drain"]),
      fakeResource("first", log),
      fakeResource("second", log),
      fakeResource("last", log, ["drain"]),
    ];
    const providers = [
      fakeProvider("provider 1", log, ["drain"]),
      fakeProvider("provider 2", log, ["drain"]),
    ];
    install([emails, [first, second], [], last, providers]);
    host.send("SIGINT");
    await settle();
    expect(log).toEqual(["emails: drain", "first: drain", "second: drain"]);
    second.succeed();
    await settle();
    expect(log).toHaveLength(3);
    first.succeed();
    await settle();
    expect(log.slice(3)).toEqual([
      "last: drain",
      "provider 1: drain",
      "provider 2: drain",
    ]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("lets every controller of an inner list refuse new calls at once", async () => {
    const [busy, other] = [1, 2].map(() =>
      createRateController({ concurrency: 1, clock }),
    ) as [RateController, RateController];
    install([[busy, other]]);
    const running = busy.wrap(
      (_: object, { signal }) =>
        new Promise<void>((resolve) =>
          signal.addEventListener("abort", () => resolve()),
        ),
    )({});
    await settle();
    host.send("SIGTERM");
    await clock.advance(19_000);
    expect(await other.wrap(async (_: object) => 1)({})).toMatchObject({
      ok: false,
      error: { type: "controller-closed" },
    });
    expect(other.snapshot().state).toBe("closed");
    await clock.advance(1_000);
    expect((await running).ok).toBe(false);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("gives an inner list of providers one share of the time", async () => {
    const stuck = [1, 2].map((id) => fakeProvider(`provider ${id}`, log));
    install([stuck], { cleanup: () => log.push("cleanup") });
    host.send("SIGTERM");
    await clock.advance(4_999);
    expect(log).toEqual(["provider 1: drain", "provider 2: drain"]);
    await clock.advance(1);
    expect(log[2]).toBe("cleanup");
    expect(errors).toEqual(
      stuck.map((resource) => ({ type: "close-timed-out", resource })),
    );
  });

  it("refuses a provider before or together with a controller", () => {
    const controller = createRateController({ concurrency: 1 });
    const provider = createInMemorySynchronization();
    const accumulator = createAsyncAccumulator(
      async (_: readonly object[]) => [],
      {
        maxBatchSize: 2,
        accumulationInterval: milliseconds(50),
      },
    );
    for (const user of [controller, accumulator]) {
      for (const resources of [
        [provider, user],
        [provider, [user]],
        [[provider], user],
        [[user, provider]],
        [[provider, user]],
      ]) {
        expect(() => install(resources)).toThrow(
          /List a synchronization provider after the controllers/,
        );
      }
    }
    expect(host.listeners()).toBe(0);
  });

  it("drains an accumulator through the controller it uses", async () => {
    const controller = createRateController({ concurrency: 1, clock });
    const accumulator = createAsyncAccumulator(
      async (items: readonly { id: number }[]) =>
        items.map(({ id }) => ({ ok: true, value: id }) as const),
      {
        maxBatchSize: 2,
        accumulationInterval: milliseconds(50),
        controller,
        clock,
      },
    );
    install([accumulator, controller]);
    const calls = [1, 2, 3].map((id) => accumulator.submit({ id }));
    host.send("SIGTERM");
    await clock.advance(50);
    expect((await Promise.all(calls)).map((it) => it.ok)).toEqual([
      true,
      true,
      true,
    ]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("closes everything Limitful makes", async () => {
    const provider = createInMemorySynchronization();
    const controller = createRateController({ concurrency: 1, clock });
    const scheduler = createProbeScheduler({ clock });
    const probe = createProbe(async () => 1, { every: seconds(1), clock });
    const queue = createDeferredRetryQueue(
      controller.wrap(async (_: object) => 1),
      { clock },
    );
    install([queue, probe, scheduler, controller, provider]);
    host.send("SIGTERM");
    await settle();
    expect(errors).toEqual([]);
    expect(controller.snapshot().state).toBe("closed");
    expect(provider.snapshot().state).toBe("closed");
    expect(queue.snapshot().state).toBe("closed");
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });
});

describe("ending in any case", () => {
  it("ends although cancelled work never ends, and says what it was", async () => {
    const stuck = fakeResource("stuck", log);
    const provider = fakeProvider("provider", log, ["cancel-pending"]);
    install([stuck, provider], { cleanup: () => log.push("cleanup") });
    host.send("SIGTERM");
    await clock.advance(20_000);
    expect(log).toEqual(["stuck: drain", "stuck: cancel-pending"]);
    // Half of the 10 seconds after the drain, so that cleaning up has its share.
    await clock.advance(5_000);
    expect(errors).toEqual([{ type: "close-timed-out", resource: stuck }]);
    expect(log.slice(2)).toEqual(["provider: cancel-pending", "cleanup"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("ends within forceExitAfter when nothing ever settles", async () => {
    const stuck = fakeResource("stuck", log);
    const provider = fakeProvider("provider", log);
    install([stuck, provider], {
      cleanup: () => new Promise(() => {}),
      forceExitAfter: seconds(4),
    });
    host.send("SIGINT");
    await pressAgain();
    await clock.advance(3_999);
    expect(host.exit).not.toHaveBeenCalled();
    await clock.advance(1);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
    expect(errors).toEqual([
      { type: "close-timed-out", resource: stuck },
      { type: "close-timed-out", resource: provider },
      { type: "cleanup-timed-out" },
    ]);
    expect(clock.pendingTimers).toBe(0);
  });

  it("reports a failed close once and goes on", async () => {
    const error = { type: "synchronization-close-failed" };
    const cause = new Error("boom");
    const failing = fakeResource("failing", log);
    failing.fail(error);
    const throwing: Closable = {
      close: () => {
        throw cause;
      },
    };
    const stuck = fakeResource("stuck", log, ["cancel-pending"]);
    install([failing, throwing, stuck]);
    host.send("SIGINT");
    await pressAgain();
    expect(errors).toEqual([
      { type: "close-failed", resource: failing, cause: error },
      { type: "close-failed", resource: throwing, cause },
    ]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("reports a cancel that hangs although the drain has ended", async () => {
    const drain = fakeResource("drain", log);
    const cancel = fakeResource("cancel", log);
    const resource: Closable = {
      close: ({ mode } = {}) => (mode === "drain" ? drain : cancel).close(),
    };
    install([resource]);
    host.send("SIGINT");
    await pressAgain();
    drain.fail({ type: "gone" });
    await clock.advance(5_000);
    expect(errors).toEqual([
      { type: "close-failed", resource, cause: { type: "gone" } },
      { type: "close-timed-out", resource },
    ]);
  });

  it("reports the error of the cancel too when it is another one", async () => {
    const drain = fakeResource("drain", log);
    const cancel = fakeResource("cancel", log);
    const failing: Closable = {
      close: ({ mode } = {}) => (mode === "drain" ? drain : cancel).close(),
    };
    const stuck = fakeResource("stuck", log, ["cancel-pending"]);
    install([failing, stuck]);
    drain.fail({ type: "first" });
    cancel.fail({ type: "second" });
    host.send("SIGINT");
    await pressAgain();
    expect(errors).toEqual([
      { type: "close-failed", resource: failing, cause: { type: "first" } },
      { type: "close-failed", resource: failing, cause: { type: "second" } },
    ]);
  });

  it("takes a close() without a result for a success", async () => {
    const closable = { close: async () => {} } as unknown as Closable;
    install([closable]);
    host.send("SIGTERM");
    await settle();
    expect(errors).toEqual([]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it.each([
    ["throws", () => { throw new Error("pool"); }], // prettier-ignore
    ["rejects", () => Promise.reject(new Error("pool"))],
  ])("reports a cleanup that %s", async (_, cleanup) => {
    install([], { cleanup });
    host.send("SIGTERM");
    await settle();
    expect(errors).toEqual([
      { type: "cleanup-failed", cause: new Error("pool") },
    ]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it.each([
    ["throws", () => { throw new Error("hook"); }], // prettier-ignore
    ["rejects", async () => { throw new Error("hook"); }], // prettier-ignore
  ])("writes to stderr when onError %s", async (_, onError) => {
    const failing = fakeResource("failing", log);
    failing.fail({ type: "gone" });
    install([failing], { onError });
    host.send("SIGTERM");
    await settle();
    const written = host.stderr.mock.calls.join("\n");
    expect(written).toContain("hook");
    expect(written).toContain("gone");
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(143);
  });

  it("reports an exit listener that throws and still exits", async () => {
    host.exit.mockImplementationOnce(() => {
      throw new Error("listener");
    });
    install([]);
    host.send("SIGTERM");
    await settle();
    expect(errors).toEqual([
      { type: "cleanup-failed", cause: new Error("listener") },
    ]);
    expect(host.exit).toHaveBeenLastCalledWith(143);
  });
});

describe("installing", () => {
  it("listens to nothing but SIGTERM and SIGINT until it is undone", () => {
    const events = process.eventNames().length;
    const undo = install([]);
    expect(process.eventNames()).toHaveLength(events + 2);
    expect(host.listeners()).toBe(2);
    undo();
    undo();
    expect(process.eventNames()).toHaveLength(events);
  });

  it("leaves other listeners alone, and calls them once per signal", async () => {
    let calls = 0;
    const other = () => calls++;
    process.on("SIGTERM", other);
    const undo = install([]);
    host.send("SIGTERM");
    await settle();
    expect(calls).toBe(1);
    undo();
    expect(process.listeners("SIGTERM")).toContain(other);
  });

  it("refuses a second installation, unless the first is undone", () => {
    const undo = install([]);
    expect(() => install([])).toThrow(/already active/);
    expect(host.listeners()).toBe(2);
    undo();
    install([]);
    expect(host.listeners()).toBe(2);
  });

  it("refuses an installation by a second copy of the package", async () => {
    install([]);
    vi.resetModules();
    const copy = await import("../src/index.js");
    expect(copy.closeOnSignals).not.toBe(closeOnSignals);
    expect(() =>
      copy.closeOnSignals([], {
        gracePeriod: seconds(20),
        onError: (error) => errors.push(error),
      }),
    ).toThrow(/already active/);
    expect(host.listeners()).toBe(2);
  });

  it("cannot be undone once a signal has arrived", async () => {
    const controller = fakeResource("controller", log, ["cancel-pending"]);
    const undo = install([controller]);
    host.send("SIGINT");
    undo();
    await pressAgain();
    expect(log).toEqual(["controller: drain", "controller: cancel-pending"]);
    expect(host.exit).toHaveBeenCalledExactlyOnceWith(130);
  });

  it("closes a resource listed twice once", async () => {
    const controller = fakeResource("controller", log, ["drain"]);
    install([controller, [controller], [controller, controller]]);
    host.send("SIGTERM");
    await settle();
    expect(log).toEqual(["controller: drain"]);
  });

  it.each([
    [{ gracePeriod: undefined }, /gracePeriod must be a duration above zero/],
    [{ gracePeriod: 0 }, /gracePeriod must be a duration above zero/],
    [{ forceExitAfter: Infinity }, /forceExitAfter must be a duration/],
    [{ onError: undefined }, /onError must be a function/],
    [{ cleanup: 5 }, /cleanup must be a function/],
    [{ clock: null }, /clock must have now\(\) and setTimer\(\)/],
    [{ clock: { now: () => 0 } }, /clock must have now\(\) and setTimer\(\)/],
  ])("refuses %o", (options, message) => {
    expect(() =>
      install([], options as unknown as CloseOnSignalsOptions),
    ).toThrow(message);
    expect(host.listeners()).toBe(0);
  });

  it.each([undefined, null])("names the options that %s lacks", (options) => {
    expect(() =>
      closeOnSignals([], options as unknown as CloseOnSignalsOptions),
    ).toThrow(/needs options with a gracePeriod and an onError/);
  });

  it("refuses something that cannot be closed", () => {
    expect(() => install([{} as Closable])).toThrow(
      /resources\[0\] has no close\(\)/,
    );
    const closable = fakeResource("closable", log);
    for (const wrong of [{}, null, [closable]] as unknown as Closable[]) {
      expect(() => install([closable, [closable, wrong]])).toThrow(
        /resources\[1\]\[1\] has no close\(\)/,
      );
    }
    expect(() => install(undefined as unknown as Closable[])).toThrow(
      /array of resources/,
    );
  });
});
