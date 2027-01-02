import type {
  AdaptiveDecision,
  AdaptiveSample,
  CapacityReason,
} from "../../adaptive-capacity.js";
import { type Duration, seconds } from "../../duration.js";

export const DEFAULT_EXIT_AFTER = seconds(5);

/** Safety pressure from which an overclock is refused or ended. */
const UNSAFE_PRESSURE = 0.8;

/**
 * An overclock is no longer needed below this share of the normal capacity. It
 * starts only when that capacity is not enough, so the two never meet.
 */
const LOW_DEMAND = 0.8;

type OverclockState = Readonly<{
  /** When demand became low. */
  quietSince?: number;
}>;

/** Asks for the ceiling while work waits, and for the normal capacity once it is enough again. */
export const overclockOnDemand =
  (exitAfter: Duration) =>
  (
    previous: OverclockState,
    sample: AdaptiveSample,
  ): AdaptiveDecision<OverclockState> => {
    const veto = vetoOf(sample);
    if (veto !== undefined) {
      return { state: {}, proposal: { type: "nominal", reason: veto } };
    }
    if (sample.isSaturated) {
      const { ceiling: capacity, phase } = sample;
      return {
        state: {},
        proposal:
          phase === "cooling-down"
            ? { type: "keep", reason: "steady" }
            : { type: "set", capacity, reason: "sustained-demand" },
      };
    }
    if (sample.isWarmingUp || sample.used >= sample.nominal * LOW_DEMAND) {
      return { state: {}, proposal: { type: "keep", reason: "steady" } };
    }
    const quietSince = previous.quietSince ?? sample.now;
    return {
      state: { quietSince },
      proposal:
        sample.now - quietSince >= exitAfter
          ? { type: "nominal", reason: "demand-fell" }
          : { type: "keep", reason: "steady" },
    };
  };

function vetoOf({
  outcome,
  safety,
}: AdaptiveSample): CapacityReason | undefined {
  if (outcome.type === "throttled") return "downstream-throttled";
  if (outcome.type === "overloaded") return "downstream-overloaded";
  switch (safety.type) {
    case "none":
      return undefined;
    case "fresh":
      return safety.pressure >= UNSAFE_PRESSURE ? "safety-pressure" : undefined;
    case "stale":
      return "stale-safety-signal";
    case "invalid":
      return "invalid-safety-signal";
  }
}
