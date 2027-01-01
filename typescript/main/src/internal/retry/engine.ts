import type { CallOptions } from "../../controller.js";
import { startWithin } from "../../controller.js";
import type { Duration } from "../../duration.js";
import { type CancellationReason, libraryError } from "../../errors.js";
import { fail } from "../../result.js";
import type { RetryContext, RetryEvent } from "../../retry.js";
import { cancelled } from "../outcomes.js";
import { isAdmissionRefusal, isTerminal } from "./failures.js";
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
  /** True if an attempt reports an aborted signal by itself. */
  cancelsItself: boolean;
  /** Waits for `delay`, or until the signal aborts. Nothing else is held meanwhile. */
  sleep: (delay: Duration, signal: AbortSignal | undefined) => Promise<void>;
  cancelReason?: () => CancellationReason;
  onEvent: (event: RetryEvent<object>) => void;
}>;

/** Repeats a call until it succeeds, may not be repeated, or has no attempts left. */
export async function runAttempts(call: RetriedCall): Promise<AttemptResult> {
  const { callId, input, options, policy } = call;
  const { priority, signal, startDeadline } = options;
  const begunAt = policy.clock.now();
  const errors: object[] = [];
  let hasStarted = false;

  const isCancelled = (): boolean => signal?.aborted ?? false;
  const cancelledAt = (stage: "pre-admission" | "executing") =>
    fail(cancelled(callId, stage, call.cancelReason?.() ?? "caller"));

  for (let attempt = 1; ; attempt++) {
    if (isCancelled()) return cancelledAt("pre-admission");
    const goesFirst = attempt > 1 && policy.goesFirst();
    const started = call.start(
      {
        ...options,
        id: callId,
        priority: goesFirst ? FIRST : priority,
        // The deadline is about the first start, so it ends with that.
        startDeadline:
          startDeadline === undefined || hasStarted
            ? undefined
            : attempt === 1
              ? startDeadline
              : startWithin(
                  Math.max(
                    0,
                    begunAt + startDeadline.duration - policy.clock.now(),
                  ) as Duration,
                ),
      },
      attempt,
    );
    const result = call.cancelsItself
      ? await started
      : await endedOrAborted(started, signal);
    if (result === "aborted") return cancelledAt("executing");
    if (result.ok) return result;

    const { error } = result;
    errors.push(error);
    const elapsedMs = policy.clock.now() - begunAt;
    hasStarted ||= !isAdmissionRefusal(error);
    const missedDeadline =
      !hasStarted &&
      startDeadline !== undefined &&
      elapsedMs >= startDeadline.duration;
    const mayRepeat = !isTerminal(error) && !missedDeadline && !isCancelled();

    const context: RetryContext<object, object> = Object.freeze({
      input,
      error,
      errors: Object.freeze([...errors]),
      attempt,
      elapsedMs,
      random: policy.random,
    });
    let retryable: boolean;
    let delay: Duration | undefined;
    try {
      retryable = mayRepeat && policy.shouldRetry(context);
      if (retryable && attempt < policy.attempts) {
        delay = policy.delayAfter(context);
      }
    } catch (cause) {
      return fail(
        libraryError({
          type: "retry-policy-threw",
          jobId: callId,
          cause,
          errors: context.errors,
        }),
      );
    }
    call.onEvent(
      Object.freeze({
        type: "attempt-failed",
        callId,
        attempt,
        error,
        elapsedMs,
        nextDelay: delay,
      }),
    );
    if (!mayRepeat) {
      return isCancelled() && !isTerminal(error)
        ? cancelledAt("executing")
        : result;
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
    await call.sleep(delay, signal);
  }
}

/** Stops waiting for a task when the signal aborts. The task may go on. */
function endedOrAborted(
  started: Promise<AttemptResult>,
  signal: AbortSignal | undefined,
): Promise<AttemptResult | "aborted"> {
  if (signal === undefined) return started;
  return new Promise((resolve) => {
    const stop = (): void => resolve("aborted");
    signal.addEventListener("abort", stop, { once: true });
    void started.then((result) => {
      signal.removeEventListener("abort", stop);
      resolve(result);
    });
    if (signal.aborted) stop();
  });
}
