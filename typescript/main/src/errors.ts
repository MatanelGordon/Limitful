/** Who stopped the work: the caller's signal, or the controller closing. */
export type CancellationReason = "caller" | "shutdown";

/** Every failure a controller can report. Narrow it by `type`. */
export type LimitfulError =
  | Readonly<{ type: "queue-full"; jobId: string }>
  | Readonly<{ type: "waiting-room-full"; jobId: string }>
  | Readonly<{ type: "deadline-unreachable"; jobId: string }>
  | Readonly<{
      type: "timed-out";
      stage: "pre-admission" | "queue-wait" | "execution";
      jobId: string;
    }>
  | Readonly<{
      type: "cancelled";
      stage: "pre-admission" | "queued" | "executing";
      reason: CancellationReason;
      jobId: string;
    }>
  | Readonly<{ type: "already-queued"; jobId: string; key: string }>
  | Readonly<{ type: "invalid-call-options"; jobId: string; reason: string }>
  | Readonly<{ type: "controller-closed"; jobId: string }>
  | Readonly<{ type: "task-threw"; jobId: string; cause: unknown }>;

/** A call that a grouped controller could not assign to a group. */
export type GroupRoutingError =
  /** `groupBy` returned a name that is not one of the groups. */
  | Readonly<{ type: "unmatched-group"; jobId: string; group: string }>
  | Readonly<{
      type: "group-resolution-failed";
      jobId: string;
      cause: unknown;
    }>;

/** A dynamic group controller tracks as many groups as it may, and all are in use. */
export type GroupCapacityError = Readonly<{
  type: "group-capacity-reached";
  jobId: string;
  group: string;
}>;

/** The error a `wrapResult` task returned, kept apart from Limitful's own errors. */
export type TaskFailed<E extends object> = Readonly<{
  type: "task-failed";
  cause: E;
}>;

/** The caller's signal stopped waiting for `close()`. The resource keeps closing. */
export type CloseError = Readonly<{ type: "close-cancelled" }>;

const libraryErrors = new WeakSet();

/** Freezes an error and remembers that Limitful, not user code, created it. */
export function libraryError<const E extends Readonly<{ type: string }>>(
  error: E,
): E {
  const frozen = Object.freeze(error);
  libraryErrors.add(frozen);
  return frozen;
}

/**
 * Tells a Limitful error from a domain error that happens to use the same
 * `type`.
 */
export function isLibraryError(
  error: unknown,
): error is Readonly<{ type: string }> {
  return (
    typeof error === "object" && error !== null && libraryErrors.has(error)
  );
}
