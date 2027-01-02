// The real clock and timers. Timers are unref'd, so an idle heartbeat never keeps the process alive.

import type { Scheduler } from './types.js';

/** A failure inside a timer callback is rethrown outside the timer, so it is never swallowed. */
function run(fn: () => void | Promise<void>): void {
  Promise.resolve()
    .then(fn)
    .catch((error: unknown) => {
      queueMicrotask(() => {
        throw error;
      });
    });
}

export const realScheduler: Scheduler = {
  now: () => Date.now(),
  after(ms, fn) {
    const timer = setTimeout(() => {
      run(fn);
    }, ms);
    timer.unref();
    return () => {
      clearTimeout(timer);
    };
  },
  every(ms, fn) {
    const timer = setInterval(() => {
      run(fn);
    }, ms);
    timer.unref();
    return () => {
      clearInterval(timer);
    };
  },
};
