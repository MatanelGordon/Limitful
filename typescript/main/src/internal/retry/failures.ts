import { isLibraryError } from "../../errors.js";
import { rootOf } from "../unfinished-work.js";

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
 * Whether this is a verdict on the call itself, which no policy can turn into
 * another attempt (D-012, D-250). A cancellation by a caller is one only if this
 * call was cancelled: otherwise the task gave up on something by itself.
 */
export const isVerdict = (error: unknown, isCancelled: boolean): boolean => {
  if (!isLibraryError(error)) return false;
  switch (error.type) {
    case "controller-closed":
    case "invalid-call-options":
      return true;
    case "cancelled":
      return isCancelled || !isByCaller(error);
    default:
      return false;
  }
};

/** Whether the error is such a verdict, or a task failed because of one. */
export const isTerminal = (error: object, isCancelled: boolean): boolean =>
  isVerdict(rootOf(error), isCancelled);

const isByCaller = (error: object): boolean =>
  "reason" in error && error.reason === "caller";

/**
 * Whether a failure is retried when the caller has no classifier: what the task
 * itself reported is, and what Limitful decided about the call is not (D-250).
 * A refusal inside the task, from a nested controller or retry, counts as a
 * refusal too. A cancellation does not: if it gets here, the task caused it.
 */
export const isOrdinary = (error: unknown): boolean => {
  const root = rootOf(error);
  return !isLibraryError(root) || root.type === "cancelled";
};
