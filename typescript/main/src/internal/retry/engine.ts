import type { CallOptions } from "../../controller.js";
import { startWithin } from "../../controller.js";
import type { Duration } from "../../duration.js";
import {
  type CancellationReason,
  isLibraryError,
  type LimitfulError,
  libraryError,
} from "../../errors.js";
import { fail } from "../../result.js";
import type { RetryContext, RetryEvent } from "../../retry.js";
import { cancelled, timedOut } from "../outcomes.js";
import type { AbortCallbacks } from "../shared-signals.js";
import { leaveRunning } from "../unfinished-work.js";
import { isAdmissionRefusal, isTerminal, isVerdict } from "./failures.js";
import type { RetryPolicy } from "./policy.js";
import type { AttemptResult } from "./starter.js";

/** Highest priority, for a retry that goes ahead of queued work. */
const FIRST = 5;

export type RetriedCall = Readonly<{
  callId: string;
  input: object;
  options: CallOptions;
  policy: RetryPolicy;
  /** Starts one attempt. */
  start: (
    options: CallOptions & Readonly<{ id: string }>,
    attempt: number,
  ) => Promise<AttemptResult>;
  /** Shared by all calls of one owner, whose calls may share a signal. */
  aborts: AbortCallbacks;
  /** True if an attempt reports an aborted signal by itself. */
  cancelsItself: boolean;
  /** True if a refusal means that the function never ran. Without a queue it always does. */
  hasQueue?: boolean;
  /** Waits for `delay`, or until the signal aborts. Nothing else is held meanwhile. */
  sleep: (delay: Duration, signal: AbortSignal | undefined) => Promise<void>;
  cancelReason?: () => CancellationReason;
  /** Called before a retry is announced. It may abort the signal to prevent the retry. */
  beforeRetry?: () => void;
  onEvent: (event: RetryEvent<object>) => void;
}>;

/**
 * Repeats a call until it succeeds, may not be repeated, or has no attempts
 * left. Never rejects: whatever a policy function or the clock throws becomes
 * the result.
 */
export async function runAttempts(call: RetriedCall): Promise<AttemptResult> {
  const errors: object[] = [];
  try {
    return await repeat(call, errors);
  } catch (cause) {
    return fail(
      libraryError({
        type: "retry-policy-threw",
        jobId: call.callId,
        cause,
        errors: Object.freeze([...errors]),
      }),
    );
  }
}

/** Adds the error of each failed attempt to `errors`. Throws what the policy throws. */
async function repeat(
  call: RetriedCall,
  errors: object[],
): Promise<AttemptResult> {
  const { callId, input, options, policy } = call;
  const { priority, signal, startDeadline } = options;
  const begunAt = policy.clock.now();
  const deadlineAt = begunAt + (startDeadline?.duration ?? Infinity);
  /** What is left of the deadline. It is about the first start, so it ends with that. */
  let deadline = startDeadline;
  let hasStarted = false;

  const isCancelled = (): boolean => signal?.aborted ?? false;
  const cancelledError = (stage: "pre-admission" | "executing") =>
    cancelled(callId, stage, call.cancelReason?.() ?? "caller");
  const cancelledAt = (stage: "pre-admission" | "executing") =>
    fail(cancelledError(stage));
  /** Between attempts, `stage` tells whether the task ever ran. */
  const cancelledBetween = () =>
    cancelledAt(hasStarted ? "executing" : "pre-admission");

  if (isCancelled()) return cancelledAt("pre-admission");
  for (let attempt = 1; ; attempt++) {
    const goesFirst = attempt > 1 && policy.goesFirst();
    const started = call.start(
      {
        ...options,
        id: callId,
        priority: goesFirst ? FIRST : priority,
        startDeadline: deadline,
      },
      attempt,
    );
    const result = call.cancelsItself
      ? await started
      : await endedOrAborted(started, signal, call.aborts);
    if (result === "aborted") {
      const error = cancelledError("executing");
      leaveRunning(error, started);
      return fail(error);
    }
    if (result.ok) return result;

    const { error } = result;
    if (isVerdict(error, isCancelled())) {
      return isCancelled() ? withReason(result, call.cancelReason?.()) : result;
    }
    const isFinal = isTerminal(error, isCancelled());
    errors.push(error);
    const elapsedMs = policy.clock.now() - begunAt;
    hasStarted ||= !call.hasQueue || !isAdmissionRefusal(error);
    const isTooLate = (wait: number): boolean =>
      !hasStarted && begunAt + elapsedMs + wait >= deadlineAt;
    const mayRepeat = !isFinal && !isTooLate(0) && !isCancelled();

    const context: RetryContext<object, object> = Object.freeze({
      input,
      error,
      errors: Object.freeze([...errors]),
      attempt,
      elapsedMs,
      random: policy.random,
    });
    const announce = (nextDelay: Duration | undefined): void =>
      call.onEvent(
        Object.freeze({
          type: "attempt-failed",
          callId,
          attempt,
          error,
          elapsedMs,
          nextDelay,
        }),
      );
    let retryable = false;
    let delay: Duration | undefined;
    try {
      retryable = mayRepeat && policy.shouldRetry(context);
      if (retryable && attempt < policy.attempts) {
        delay = policy.delayAfter(context);
      }
    } catch (cause) {
      announce(undefined);
      throw cause;
    }
    if (delay !== undefined) call.beforeRetry?.();
    const mayWait = delay !== undefined && !isCancelled() && !isTooLate(delay);
    announce(mayWait ? delay : undefined);
    if (!mayRepeat) {
      return isCancelled() && !isFinal ? cancelledBetween() : result;
    }
    if (delay === undefined) {
      return !retryable && attempt === 1
        ? result
        : fail(
            libraryError({
              type: "retry-exhausted",
              reason: retryable ? "no-attempts-left" : "not-retryable",
              attempts: attempt,
              errors: context.errors,
            }),
          );
    }
    if (mayWait) await call.sleep(delay, signal);
    if (isCancelled()) return cancelledBetween();
    if (!mayWait) {
      return fail(
        libraryError({ type: "deadline-unreachable", jobId: callId }),
      );
    }
    if (hasStarted) {
      deadline = undefined;
    } else if (startDeadline !== undefined) {
      const left = deadlineAt - policy.clock.now();
      // The timer of the wait may have been late.
      if (left <= 0) return fail(timedOut(callId, "pre-admission"));
      deadline = startWithin(left as Duration);
    }
  }
}

/** A controller that saw the signal abort blames the caller, but this queue may have closed. */
function withReason(
  result: AttemptResult,
  reason: CancellationReason | undefined,
): AttemptResult {
  if (result.ok || reason !== "shutdown") return result;
  const error = result.error as LimitfulError;
  return isLibraryError(error) && error.type === "cancelled"
    ? fail(cancelled(error.jobId, error.stage, reason))
    : result;
}

/**
 * Stops waiting for a task when the signal aborts. The task may go on, which is
 * noted at once: whoever gave the signal may react to it before the caller does.
 */
function endedOrAborted(
  started: Promise<AttemptResult>,
  signal: AbortSignal | undefined,
  aborts: AbortCallbacks,
): Promise<AttemptResult | "aborted"> {
  if (signal === undefined) return started;
  return new Promise((resolve) => {
    const stop = (): void => {
      leaveRunning(signal, started);
      resolve("aborted");
    };
    if (signal.aborted) {
      stop();
      return;
    }
    aborts.add(signal, stop);
    void started.then((result) => {
      aborts.remove(signal, stop);
      resolve(result);
    });
  });
}
