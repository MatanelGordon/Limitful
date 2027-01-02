import { vi } from "vitest";
import { settle } from "./virtual-clock.js";

type Listener = (error: unknown) => void;

// The tests of this package have no types for Node.
const node = globalThis as unknown as Readonly<{
  process: Readonly<{
    listeners(event: string): Listener[];
    removeAllListeners(event: string): void;
    on(event: string, listener: Listener): void;
  }>;
  setImmediate(callback: () => void): void;
}>;

/**
 * Collects everything that would end a Node process: uncaught exceptions,
 * unhandled rejections and what the library throws from a microtask. Vitest's
 * own handlers are set aside meanwhile, so that a test can tell what happened.
 */
export function watchProcess(): {
  crashes: unknown[];
  /** Lets Node notice rejections, then puts everything back. */
  stop: () => Promise<unknown[]>;
} {
  const crashes: unknown[] = [];
  const events = ["uncaughtException", "unhandledRejection"] as const;
  const collect = (error: unknown): void => void crashes.push(error);
  const saved = events.map((event) => node.process.listeners(event));
  for (const event of events) {
    node.process.removeAllListeners(event);
    node.process.on(event, collect);
  }
  const enqueue = globalThis.queueMicrotask;
  const spy = vi
    .spyOn(globalThis, "queueMicrotask")
    .mockImplementation((work) => {
      enqueue(() => {
        try {
          work();
        } catch (error) {
          crashes.push(error);
        }
      });
    });
  return {
    crashes,
    stop: async () => {
      await settle();
      // Node reports rejections between turns of the event loop.
      await new Promise<void>((resolve) => node.setImmediate(resolve));
      spy.mockRestore();
      events.forEach((event, index) => {
        node.process.removeAllListeners(event);
        for (const listener of saved[index] ?? []) {
          node.process.on(event, listener);
        }
      });
      return crashes;
    },
  };
}

/** Counts how often a promise settled, and keeps what it settled with. */
export type Tracked<Value> = {
  readonly promise: PromiseLike<Value>;
  settled: number;
  value: Value | undefined;
  rejection: unknown;
};

export function track<Value>(promise: PromiseLike<Value>): Tracked<Value> {
  const tracked: Tracked<Value> = {
    promise,
    settled: 0,
    value: undefined,
    rejection: undefined,
  };
  void promise.then(
    (value) => {
      tracked.settled++;
      tracked.value = value;
    },
    (error: unknown) => {
      tracked.settled++;
      tracked.rejection = error;
    },
  );
  return tracked;
}

/** Throws something that is no `Error`, and that cannot even be printed. */
export const throwBare = (): never => {
  throw Object.create(null);
};

/** Looks like a promise, and throws as soon as it is awaited. */
export const brokenThenable = (): unknown => ({
  // oxlint-disable-next-line unicorn/no-thenable -- a broken one is the point
  then: () => {
    throw new Error("boom");
  },
});

/** Values that no user function should return. */
export const GARBAGE: readonly Readonly<{ name: string; value: unknown }>[] = [
  { name: "undefined", value: undefined },
  { name: "null", value: null },
  { name: "a number", value: 7 },
  { name: "NaN", value: Number.NaN },
  { name: "a string", value: "nonsense" },
  { name: "an empty object", value: {} },
  { name: "a symbol", value: Symbol("garbage") },
  { name: "an object without a prototype", value: Object.create(null) },
  {
    name: "an object whose toString throws",
    value: {
      toString: () => {
        throw new Error("no text");
      },
    },
  },
];
