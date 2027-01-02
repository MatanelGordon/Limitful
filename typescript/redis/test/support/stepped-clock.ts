import type { Clock } from "limitful";
import type { VirtualClock } from "../../../main/test/support/virtual-clock.js";

/**
 * A wall clock that somebody sets. Its time can jump, while its timers run for
 * as long as they were asked to, like `Date.now()` with `setTimeout`.
 */
export function steppedClock(real: VirtualClock) {
  let offset = 0;
  return {
    now: () => real.now() + offset,
    setTimer: (callback: () => void, delay: number) =>
      real.setTimer(callback, delay),
    step: (by: number) => {
      offset += by;
    },
  } satisfies Clock & Record<string, unknown>;
}
