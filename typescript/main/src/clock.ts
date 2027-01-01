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
    let remaining = Math.max(0, Math.ceil(delay));
    let handle: unknown;
    const arm = (): void => {
      const step = Math.min(remaining, LONGEST_TIMEOUT);
      remaining -= step;
      handle = setTimeout(() => (remaining > 0 ? arm() : callback()), step);
      if (options?.background) {
        (handle as { unref?: () => void }).unref?.();
      }
    };
    arm();
    return { cancel: () => clearTimeout(handle as number) };
  },
});
