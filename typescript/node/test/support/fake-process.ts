import process from "node:process";
import { vi } from "vitest";

const EVENTS = ["SIGTERM", "SIGINT", "exit", "beforeExit"] as const;

/**
 * Lets a test send signals to this process without ending it. `restore` removes
 * every listener the test added, so that the test runner can exit as usual.
 */
export function fakeProcess() {
  const before = EVENTS.map((event) => process.rawListeners(event));
  for (const event of EVENTS) process.removeAllListeners(event);
  const exit = vi
    .spyOn(process, "exit")
    .mockImplementation((() => undefined) as unknown as () => never);
  const stderr = vi.spyOn(process.stderr, "write").mockReturnValue(true);
  return {
    exit,
    stderr,
    /** What the operating system does, as far as the listeners can tell. */
    send: (signal: "SIGTERM" | "SIGINT") =>
      process.emit(signal, signal, signal === "SIGTERM" ? 15 : 2),
    /** Node does this when nothing is left that could keep the process running. */
    runOutOfWork: () => process.emit("beforeExit", 0),
    listeners: () =>
      process.listenerCount("SIGTERM") + process.listenerCount("SIGINT"),
    restore: () => {
      vi.restoreAllMocks();
      for (const [index, event] of EVENTS.entries()) {
        process.removeAllListeners(event);
        for (const listener of before[index] ?? []) {
          process.on(event, listener);
        }
      }
    },
  };
}
