/** A scheduled callback that has not run yet. */
export type ClockTimer = Readonly<{
  /** Prevents the callback from running. Safe to call more than once. */
  cancel(): void;
}>;

export type ClockTimerOptions = Readonly<{
  /** The timer must not keep a Node process alive on its own. */
  background?: boolean;
}>;

/**
 * The time source every Limitful utility uses. Supply your own to control time
 * in tests.
 *
 * `now()` must never go backwards, and a callback must never run before its
 * delay has passed according to `now()`. Running late is allowed.
 */
export interface Clock {
  /** The current time in milliseconds, on a timeline that never goes backwards. */
  now(): number;
  /** Runs `callback` once, after `delay` milliseconds. */
  setTimer(
    callback: () => void,
    delay: number,
    options?: ClockTimerOptions,
  ): ClockTimer;
}

// Longer delays overflow the signed 32-bit value timers use and fire at once.
const LONGEST_TIMEOUT = 2_147_483_647;

/** What only some hosts have. Looked up when it is used, so that tests can replace it. */
type Host = Readonly<{
  setImmediate?: (callback: () => void) => unknown;
  clearImmediate?: (handle: unknown) => void;
  MessageChannel?: new () => Readonly<{
    port1: Readonly<{
      addEventListener: (type: "message", listener: () => void) => void;
      removeEventListener: (type: "message", listener: () => void) => void;
      start: () => void;
      close: () => void;
    }>;
    port2: Readonly<{ postMessage: (message: unknown) => void }>;
  }>;
}>;

/** In Node, lets the process exit before the timer fires. */
const release = (handle: unknown): void =>
  (handle as { unref?: () => void }).unref?.();

/**
 * Runs `callback` as soon as other waiting work has had its turn. Timers would
 * take at least 1 ms in Node and, when repeated, 4 ms in browsers.
 */
function runSoon(
  callback: () => void,
  isBackground: boolean,
): ClockTimer | undefined {
  const host = globalThis as Host;
  if (typeof host.setImmediate === "function") {
    const handle = host.setImmediate(callback);
    if (isBackground) release(handle);
    return { cancel: () => host.clearImmediate?.(handle) };
  }
  if (typeof host.MessageChannel !== "function") return undefined;
  const { port1, port2 } = new host.MessageChannel();
  const run = (): void => {
    cancel();
    callback();
  };
  // An open port would keep the channel, and some processes, alive.
  const cancel = (): void => {
    port1.removeEventListener("message", run);
    port1.close();
  };
  port1.addEventListener("message", run);
  port1.start();
  port2.postMessage(undefined);
  if (isBackground) release(port1);
  return { cancel };
}

/**
 * The default clock. `now()` starts at the Unix time of process start and then
 * advances monotonically, so a wall-clock correction cannot release work early.
 */
export const systemClock: Clock = Object.freeze({
  now: () => performance.timeOrigin + performance.now(),
  setTimer(
    callback: () => void,
    delay: number,
    options?: ClockTimerOptions,
  ): ClockTimer {
    const isBackground = options?.background ?? false;
    let remaining = Math.max(0, Math.ceil(delay));
    const soon = remaining === 0 ? runSoon(callback, isBackground) : undefined;
    if (soon !== undefined) return soon;
    let handle: unknown;
    const arm = (): void => {
      const step = Math.min(remaining, LONGEST_TIMEOUT);
      remaining -= step;
      handle = setTimeout(() => (remaining > 0 ? arm() : callback()), step);
      if (isBackground) release(handle);
    };
    arm();
    return { cancel: () => clearTimeout(handle as number) };
  },
});
