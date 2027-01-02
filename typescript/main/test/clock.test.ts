import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { milliseconds, minutes, seconds, systemClock } from "../src/index.js";
import { TimeQueue } from "../src/internal/time-queue.js";
import { VirtualClock } from "./support/virtual-clock.js";

describe("durations", () => {
  it("converts to milliseconds", () => {
    expect([milliseconds(5), seconds(1.5), minutes(2)]).toEqual([
      5, 1_500, 120_000,
    ]);
  });

  it.each([-1, Number.NaN, Infinity])("rejects %d", (value) => {
    expect(() => seconds(value)).toThrow(/seconds\(/);
  });
});

describe("systemClock", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("is close to the Unix time and never goes back", () => {
    vi.useRealTimers();
    const first = systemClock.now();
    expect(Math.abs(first - Date.now())).toBeLessThan(60_000);
    expect(systemClock.now()).toBeGreaterThanOrEqual(first);
  });

  it("fires once, never early, and not after a cancel", () => {
    const calls: string[] = [];
    systemClock.setTimer(() => calls.push("a"), 10.2);
    const cancelled = systemClock.setTimer(() => calls.push("b"), 5);
    cancelled.cancel();
    cancelled.cancel();
    vi.advanceTimersByTime(10);
    expect(calls).toEqual([]);
    vi.advanceTimersByTime(1);
    expect(calls).toEqual(["a"]);
  });

  // setTimeout fires at once for delays beyond 2^31 - 1 ms
  it("supports delays longer than setTimeout does", () => {
    let fired = 0;
    const month = 30 * 24 * 60 * 60 * 1_000;
    systemClock.setTimer(() => fired++, month, { background: true });
    vi.advanceTimersByTime(month - 1);
    expect(fired).toBe(0);
    vi.advanceTimersByTime(1);
    expect(fired).toBe(1);
  });
});

/** Replaces what the host offers and records what the clock does with it. */
function stubHost(names: readonly string[]) {
  const log: string[] = [];
  const due = new Map<object, () => void>();
  const soon = (name: string) => (callback: () => void) => {
    log.push(name);
    const handle = { unref: () => log.push("unref") };
    due.set(handle, callback);
    return handle;
  };
  class Channel {
    port1 = {
      listener: undefined as (() => void) | undefined,
      addEventListener: (_: "message", listener: () => void) => {
        this.port1.listener = listener;
      },
      removeEventListener: () => {
        this.port1.listener = undefined;
      },
      start: () => {},
      close: () => log.push("close"),
      unref: () => log.push("unref"),
    };
    port2 = {
      postMessage: () => soon("message")(() => this.port1.listener?.()),
    };
  }
  const host: Record<string, unknown> = {
    setImmediate: soon("immediate"),
    MessageChannel: Channel,
    setTimeout: soon("timeout"),
  };
  for (const name of Object.keys(host)) {
    vi.stubGlobal(name, names.includes(name) ? host[name] : undefined);
  }
  const clear = (handle: object): void => {
    log.push("clear");
    due.delete(handle);
  };
  vi.stubGlobal("clearImmediate", clear);
  vi.stubGlobal("clearTimeout", clear);
  return { fire: () => due.forEach((callback) => callback()), log };
}

describe("systemClock without a delay", () => {
  afterEach(() => vi.unstubAllGlobals());

  it.each([
    [["setImmediate", "MessageChannel", "setTimeout"], ["immediate"]],
    [
      ["MessageChannel", "setTimeout"],
      ["message", "close"],
    ],
    [["setTimeout"], ["timeout"]],
  ])("uses the fastest of %j", (names, expected) => {
    const { fire, log } = stubHost(names);
    let calls = 0;
    systemClock.setTimer(() => calls++, 0);
    expect(calls).toBe(0);
    fire();
    expect(calls).toBe(1);
    expect(log).toEqual(expected);
  });

  it("keeps using a timer for a delay", () => {
    const { log } = stubHost(["setImmediate", "MessageChannel", "setTimeout"]);
    systemClock.setTimer(() => {}, 0.1);
    expect(log).toEqual(["timeout"]);
  });

  it.each([
    [["setImmediate"], ["immediate", "unref", "clear", "clear"]],
    [["MessageChannel"], ["message", "unref", "close", "close"]],
    [["setTimeout"], ["timeout", "unref", "clear", "clear"]],
  ])("can be cancelled and lets a process exit: %j", (names, expected) => {
    const { fire, log } = stubHost(names);
    let calls = 0;
    const timer = systemClock.setTimer(() => calls++, 0, { background: true });
    timer.cancel();
    timer.cancel();
    fire();
    expect(calls).toBe(0);
    expect(log).toEqual(expected);
  });
});

describe("TimeQueue", () => {
  // TC-019: one armed timer, whatever the number of entries
  it("runs entries in order behind a single timer", async () => {
    const clock = new VirtualClock(0);
    const log: number[] = [];
    const queue: TimeQueue = new TimeQueue(clock, () => queue.runDue());
    const times = [50, 10, 40, 10, 30, 20, 60, 5];
    const entries = times.map((at) => queue.add(at, () => log.push(at)));
    expect(clock.pendingTimers).toBe(1);
    queue.remove(entries[4]);
    queue.remove(entries[4]);
    queue.remove(undefined);
    await clock.advance(45);
    expect(log).toEqual([5, 10, 10, 20, 40]);
    expect(queue.size).toBe(2);
    queue.clear();
    expect(clock.pendingTimers).toBe(0);
    await clock.advance(100);
    expect(log).toHaveLength(5);
  });

  it("arms again after a clock that threw once", async () => {
    const clock = new VirtualClock(0);
    let isBroken = false;
    const log: number[] = [];
    const queue: TimeQueue = new TimeQueue(
      {
        now: () => clock.now(),
        setTimer: (callback, delay) => {
          if (isBroken) throw new Error("clock");
          return clock.setTimer(callback, delay);
        },
      },
      () => queue.runDue(),
    );
    const add = (at: number) => queue.add(at, () => log.push(at));
    add(100);
    isBroken = true;
    expect(() => add(10)).toThrow("clock");
    isBroken = false;
    // The timer for 100 is gone, so an entry after it must set one too.
    add(200);
    await clock.advance(200);
    expect(log).toEqual([10, 100, 200]);
  });

  it("arms again after a callback that threw", async () => {
    const clock = new VirtualClock(0);
    const log: number[] = [];
    const queue: TimeQueue = new TimeQueue(clock, () => queue.runDue());
    queue.add(10, () => {
      throw new Error("callback");
    });
    queue.add(20, () => log.push(20));
    await expect(clock.advance(15)).rejects.toThrow("callback");
    await clock.advance(10);
    expect(log).toEqual([20]);
  });

  it("stays sorted under random additions and removals", async () => {
    const clock = new VirtualClock(0);
    const log: number[] = [];
    const queue: TimeQueue = new TimeQueue(clock, () => queue.runDue());
    let seed = 7;
    const random = (below: number): number => {
      seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648;
      return seed % below;
    };
    const expected: number[] = [];
    for (let index = 0; index < 500; index++) {
      const at = random(1_000);
      const entry = queue.add(at, () => log.push(at));
      if (random(3) === 0) queue.remove(entry);
      else expected.push(at);
    }
    await clock.advance(1_000);
    expect(log).toEqual(expected.sort((a, b) => a - b));
    expect(clock.pendingTimers).toBe(0);
  });
});
