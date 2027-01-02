// INV-12: every function and resource that closeOnSignals takes, failing
// in every way or calling back. The process still ends, once, and nothing is
// left to crash it.
import process from "node:process";
import { createRateController, type LimitfulResult, seconds } from "limitful";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  watchProcess,
  brokenThenable,
} from "../../main/test/support/hardening-faults.js";
import { settle, VirtualClock } from "../../main/test/support/virtual-clock.js";
import {
  type Closable,
  closeOnSignals,
  type CloseOnSignalsOptions,
  type ShutdownError,
} from "../src/index.js";
import { fakeProcess } from "./support/fake-process.js";

let host: ReturnType<typeof fakeProcess>;
let watch: ReturnType<typeof watchProcess>;
beforeEach(() => {
  watch = watchProcess();
  host = fakeProcess();
});
afterEach(async () => {
  host.restore();
  expect((await watch.stop()).map(String), "would crash Node").toEqual([]);
});

const boom = (): never => {
  throw new Error("boom");
};

const done = () => Promise.resolve({ ok: true, value: undefined });

const CLOSES: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  rejects: () => Promise.reject(new Error("rejected")),
  "returns a thenable that throws": brokenThenable,
  "returns nothing": () => undefined,
  "returns null": () => null,
  "returns a number": () => 7,
  "resolves nonsense": () => Promise.resolve("nonsense"),
  "resolves a failure": () =>
    Promise.resolve({ ok: false, error: { type: "broken" } }),
  "resolves a failure without an error": () => Promise.resolve({ ok: false }),
  "never settles": () => new Promise(() => {}),
  "sends SIGTERM": () => {
    host.send("SIGTERM");
    return done();
  },
  "sends SIGINT": () => {
    host.send("SIGINT");
    return done();
  },
};

const HOOKS: Readonly<Record<string, () => unknown>> = {
  throws: boom,
  rejects: () => Promise.reject(new Error("rejected")),
  "returns a thenable that throws": brokenThenable,
  "returns a number": () => 7,
  "sends SIGTERM": () => void host.send("SIGTERM"),
  "sends SIGINT": () => void host.send("SIGINT"),
};

async function shutDown(
  resource: Closable,
  options: Partial<CloseOnSignalsOptions> = {},
) {
  const clock = new VirtualClock();
  const errors: ShutdownError[] = [];
  const controller = createRateController({ concurrency: 1, clock });
  const closed: string[] = [];
  const last: Closable = {
    close: () => {
      closed.push("last");
      return done() as Promise<LimitfulResult<void, never>>;
    },
  };
  closeOnSignals([resource, controller, last], {
    gracePeriod: seconds(20),
    onError: (error) => errors.push(error),
    clock,
    ...options,
  });
  void controller.wrap(() => 1)({});
  host.send("SIGTERM");
  await settle();
  await clock.advance(120_000);
  expect(host.exit, "the process ends once").toHaveBeenCalledTimes(1);
  expect(controller.snapshot().state).toBe("closed");
  expect(closed.length).toBeGreaterThan(0);
  return { errors };
}

describe("a resource", () => {
  it.each(Object.keys(CLOSES))("whose close %s", async (fault) => {
    await shutDown({ close: CLOSES[fault] as Closable["close"] });
  });
});

describe("cleanup", () => {
  it.each([...Object.keys(HOOKS), "never settles"])(
    "that %s",
    async (fault) => {
      await shutDown(
        { close: done as Closable["close"] },
        {
          cleanup: HOOKS[fault] ?? (() => new Promise(() => {})),
        },
      );
    },
  );
});

describe("onError", () => {
  it.each(Object.keys(HOOKS))("that %s", async (fault) => {
    await shutDown(
      { close: CLOSES["rejects"] as Closable["close"] },
      { onError: HOOKS[fault] as () => void, cleanup: boom },
    );
    expect(process.listenerCount("SIGTERM")).toBeLessThanOrEqual(1);
  });
});
