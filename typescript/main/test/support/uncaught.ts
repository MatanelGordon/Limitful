import { vi } from "vitest";

/**
 * Collects what the library throws for the runtime to report as an uncaught
 * exception, which would otherwise fail the test run. Call `stop` at the end.
 */
export function collectUncaught(): { errors: unknown[]; stop: () => void } {
  const errors: unknown[] = [];
  const enqueue = globalThis.queueMicrotask;
  const spy = vi
    .spyOn(globalThis, "queueMicrotask")
    .mockImplementation((work) => {
      enqueue(() => {
        try {
          work();
        } catch (error) {
          errors.push(error);
        }
      });
    });
  return { errors, stop: () => spy.mockRestore() };
}
