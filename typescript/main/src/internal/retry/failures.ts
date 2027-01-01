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
      return true;
    case "timed-out":
      return "stage" in error && error.stage !== "execution";
    default:
      return false;
  }
};

/** No policy can turn these into another attempt (D-012, D-250). */
export const isTerminal = (error: object): boolean =>
  isLibraryError(error) &&
  (error.type === "cancelled" ||
    error.type === "controller-closed" ||
    error.type === "invalid-call-options");

/**
 * Whether a failure is retried when the caller has no classifier: what the task
 * itself reported is, and what Limitful decided about the call is not (D-250).
 * A refusal inside the task, from a nested controller or retry, counts as a
 * refusal too.
 */
export function isOrdinary(error: unknown): boolean {
  if (error instanceof LimitfulException) return isOrdinary(error.error);
  if (!isLibraryError(error)) return true;
  return (
    (error.type === "task-threw" || error.type === "task-failed") &&
    "cause" in error &&
    isOrdinary(error.cause)
  );
}
