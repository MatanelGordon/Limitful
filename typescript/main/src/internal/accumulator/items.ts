import type {
  AccumulatorError,
  BatchTrigger,
  CompensationContext,
} from "../../async-accumulator.js";
import type { TaskFailed } from "../../errors.js";
import type { LimitfulResult } from "../../result.js";
import type { Linked } from "../job-list.js";
import type { TimeEntry } from "../time-queue.js";
import type { Epoch } from "./flush-barrier.js";

export type ItemOutcome = LimitfulResult<
  unknown,
  TaskFailed<object> | AccumulatorError
>;

/** One submitted input. Only the batcher and its runner change it. */
export interface Item extends Linked<Item> {
  readonly id: string;
  readonly input: object;
  readonly weight: number;
  readonly signal: AbortSignal | undefined;
  /** Delivers the outcome to the caller. */
  readonly deliver: (outcome: ItemOutcome) => void;
  readonly epoch: Epoch;
  /** `batched` means committed to a batch whose function has not been called yet. */
  stage: "waiting" | "queued" | "batched" | "executing";
  /** The caller has its outcome. */
  settled: boolean;
  batch: Batch | undefined;
  timer: TimeEntry | undefined;
}

/** Items committed to one call of the batch function. */
export type Batch = {
  readonly id: string;
  readonly trigger: BatchTrigger;
  /** In submission order. Callers that leave before the start are dropped at the start. */
  items: readonly Item[];
  /** Items whose callers still wait, and their weight. */
  pending: number;
  pendingWeight: number;
  readonly abort: AbortController;
  startedAt: number | undefined;
  /** Settles with the one call of the batch function. Undefined until someone asks for it. */
  run: Promise<void> | undefined;
  /** The batch function returned, threw, or was never called. */
  ended: boolean;
  interruptedBy: CompensationContext<object, unknown, object>["interruptedBy"];
  timers: readonly TimeEntry[];
};
