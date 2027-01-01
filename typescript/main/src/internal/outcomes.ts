import {
  type CancellationReason,
  type LimitfulError,
  libraryError,
} from "../errors.js";
import type { Job, JobOutcome } from "./job.js";

export type WaitingStage = "pre-admission" | "queue-wait";

/** The stage a job that has not started would time out in. */
export const waitingStageOf = (job: Job): WaitingStage =>
  job.stage === "waiting" ? "pre-admission" : "queue-wait";

export const threw = (job: Job, cause: unknown): JobOutcome => ({
  ok: false,
  error: libraryError({ type: "task-threw", jobId: job.id, cause }),
});

export const timedOut = (
  jobId: string,
  stage: WaitingStage | "execution",
): LimitfulError => libraryError({ type: "timed-out", stage, jobId });

export const cancelled = (
  jobId: string,
  stage: "pre-admission" | "queued" | "executing",
  reason: CancellationReason,
): LimitfulError => libraryError({ type: "cancelled", stage, reason, jobId });
