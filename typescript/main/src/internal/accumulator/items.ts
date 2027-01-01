import type {
  AccumulatorError,
  BatchTrigger,
  CompensationContext,
} from "../../async-accumulator.js";
import type { TaskFailed } from "../../errors.js";
import type { LimitfulResult } from "../../result.js";
import type { TimeEntry } from "../time-queue.js";

export type ItemOutcome = LimitfulResult<
  unknown,
  TaskFailed<object> | AccumulatorError
>;

/** One submitted input. Only the batcher changes it. */
export type Item = {
  readonly id: string;
  readonly sequence: number;
  readonly input: object;
  readonly weight: number;
  readonly settle: (outcome: ItemOutcome) => void;
  readonly signal: AbortSignal | undefined;
  onAbort: (() => void) | undefined;
  /** `batched` means committed to a batch whose function has not been called yet. */
  stage: "waiting" | "queued" | "batched" | "executing";
  /** The caller has its outcome. */
  settled: boolean;
  timer: TimeEntry | undefined;
};

/** Items committed to one call of the batch function. */
export type Batch = {
  readonly id: string;
  readonly trigger: BatchTrigger;
  /** Shrinks until the function is called, if callers leave before that. */
  items: readonly Item[];
  readonly abort: AbortController;
  startedAt: number | undefined;
  /** The batch function returned, threw, or was never called. */
  ended: boolean;
  interruptedBy: CompensationContext<object, unknown, object>["interruptedBy"];
  /** Items whose callers gave up after the start. */
  readonly abandoned: Item[];
  timers: TimeEntry[];
};
