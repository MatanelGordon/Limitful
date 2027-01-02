import { constants } from "node:os";
import process from "node:process";

export type Signal = "SIGTERM" | "SIGINT";

/**
 * Ends the process the way the signal would have ended it without a handler, so
 * that shells and service managers see a process that was stopped by a signal.
 */
export function endProcess(
  signal: Signal,
  onListenerError: (cause: unknown) => void,
): void {
  const status = 128 + constants.signals[signal];
  if (process.platform !== "win32") {
    // Added last, so it runs after the `exit` listeners of the application. If
    // the signal has no effect, as for process 1 of a container, the status does.
    process.once("exit", () => {
      process.removeAllListeners(signal);
      process.kill(process.pid, signal);
    });
  }
  try {
    process.exit(status);
  } catch (cause) {
    onListenerError(cause);
    process.exit(status);
  }
}
