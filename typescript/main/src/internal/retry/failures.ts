import { isLibraryError } from "../../errors.js";
import { LimitfulException } from "../../result.js";

/** The call ended before a task started. Another attempt may still be the first start. */
export const isAdmissionRefusal = (error: object): boolean => {
  if (!isLibraryError(error)) return false;
  switch (error.type) {
    case "queue-full":
    case "waiting-room-full":
    case "deadline-unreachable":
    case "already-queued":
    case "group-capacity-reached":
    case "unmatched-group":
    case "group-resolution-failed":
      return true;
    case "retry-exhausted":
      return (
        "errors" in error &&
        (error.errors as readonly object[]).every(isAdmissionRefusal)
      );
    case "timed-out":
      return "stage" in error && error.stage !== "execution";
    default:
      return false;
  }
};

/**
 * What first went wrong. It looks through the layers that a controller and
 * `orThrow()` add when they are used inside a task.
 */
function rootOf(error: unknown): unknown {
  if (error instanceof LimitfulException) return rootOf(error.error);
  return isLibraryError(error) &&
    (error.type === "task-threw" || error.type === "task-failed") &&
    "cause" in error
    ? rootOf(error.cause)
    : error;
}

/** No policy can turn these into another attempt (D-012, D-250). */
export const isTerminal = (error: object): boolean => {
  const root = rootOf(error);
  return (
    isLibraryError(root) &&
    (root.type === "cancelled" ||
      root.type === "controller-closed" ||
      root.type === "invalid-call-options")
  );
};

/**
 * Whether a failure is retried when the caller has no classifier: what the task
 * itself reported is, and what Limitful decided about the call is not (D-250).
 * A refusal inside the task, from a nested controller or retry, counts as a
 * refusal too.
 */
export const isOrdinary = (error: unknown): boolean =>
  !isLibraryError(rootOf(error));
