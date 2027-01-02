import type {
  AdaptiveOutcome,
  AdaptiveSample,
  AdaptiveSettings,
} from "../../adaptive-capacity.js";
import { ignoreRejection } from "../user-values.js";

type Signal = keyof AdaptiveSample["outcomes"];

/** Strongest first. */
const SIGNALS: readonly Signal[] = [
  "throttled",
  "overloaded",
  "transient-failure",
  "success",
];

function classOf(
  outcome: AdaptiveOutcome,
  classify: AdaptiveSettings["classify"],
): string {
  if (classify === undefined) {
    return outcome.ok ? "success" : "transient-failure";
  }
  // The cast covers a classifier that is not type checked.
  const returned = classify(outcome) as { type?: unknown } | undefined;
  ignoreRejection(returned);
  return String(returned?.type);
}

/** Counts what ended tasks say about capacity since the last sample. */
export class OutcomeTally {
  #counts = emptyCounts();

  /** Throws what the classifier throws, or if its answer is not an outcome class. */
  add(outcome: AdaptiveOutcome, classify: AdaptiveSettings["classify"]): void {
    // Cancelling says nothing about the dependency.
    if (!outcome.ok && outcome.error.type === "cancelled") return;
    const type = classOf(outcome, classify);
    switch (type) {
      case "success":
      case "throttled":
      case "overloaded":
      case "transient-failure":
        this.#counts[type]++;
        return;
      case "caller-error":
      case "ignore":
      case "cancelled":
        return;
      default:
        throw new TypeError(
          `classify must return an outcome class such as { type: "throttled" }. Received type ${type}.`,
        );
    }
  }

  /** Something asked for less load since the last sample. */
  get hasPressure(): boolean {
    return this.#counts.throttled > 0 || this.#counts.overloaded > 0;
  }

  /** Returns the counts and starts again from zero. */
  take(): Pick<AdaptiveSample, "outcome" | "outcomes"> {
    const outcomes = Object.freeze(this.#counts);
    this.#counts = emptyCounts();
    const strongest = SIGNALS.find((type) => outcomes[type] > 0);
    return {
      outcome: Object.freeze({ type: strongest ?? "ignore" }),
      outcomes,
    };
  }
}

const emptyCounts = (): Record<Signal, number> => ({
  success: 0,
  throttled: 0,
  overloaded: 0,
  "transient-failure": 0,
});
