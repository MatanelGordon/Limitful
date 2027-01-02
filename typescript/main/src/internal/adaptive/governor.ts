import type {
  CapacityPhase,
  CapacityProposal,
  CapacityReason,
} from "../../adaptive-capacity.js";
import type { PolicySettings } from "./settings.js";

/** What capacity may be. Always `minimum <= nominal <= ceiling`. */
export type Bounds = Readonly<{
  minimum: number;
  nominal: number;
  ceiling: number;
}>;

/** Everything that decides whether a proposal is followed. */
export type CapacityState = Readonly<{
  effective: number;
  /** Since when every proposal asked for more. */
  askingSince: number | undefined;
  overclockedSince: number | undefined;
  coolingUntil: number;
  reason: CapacityReason | undefined;
  /** The proposal that was rounded up to `effective`. Repeating it changes nothing. */
  roundedUp?: number | undefined;
}>;

export type Rules = Bounds &
  Pick<PolicySettings, "enterAfter" | "overclockFor" | "cooldown">;

export function rulesFor(settings: PolicySettings, ceiling: number): Rules {
  const nominal = Math.min(settings.nominal ?? ceiling, ceiling);
  const { cooldown, enterAfter, overclockFor } = settings;
  return {
    minimum: Math.min(settings.minimum, nominal),
    nominal,
    ceiling,
    enterAfter,
    overclockFor,
    cooldown,
  };
}

export const initialCapacity = ({ nominal }: Bounds): CapacityState => ({
  effective: nominal,
  askingSince: undefined,
  overclockedSince: undefined,
  coolingUntil: -Infinity,
  reason: undefined,
});

/** Changes capacity without asking whether that is allowed yet. */
export function moveTo(
  state: CapacityState,
  capacity: number,
  reason: CapacityReason,
  rules: Rules,
  now: number,
): CapacityState {
  const isOver = capacity > rules.nominal;
  const wasOver = state.overclockedSince !== undefined;
  return {
    effective: capacity,
    askingSince: undefined,
    overclockedSince: isOver ? (state.overclockedSince ?? now) : undefined,
    coolingUntil:
      wasOver && !isOver ? now + rules.cooldown : state.coolingUntil,
    ...(capacity === state.effective
      ? { reason: state.reason, roundedUp: state.roundedUp }
      : { reason }),
  };
}

/** When the current overclock has to end, or Infinity. */
export const expiryOf = (state: CapacityState, rules: Rules): number =>
  (state.overclockedSince ?? Infinity) + rules.overclockFor;

/** Rounding in a proposal such as `effective * 1.1`, which is no wish for more. */
const ROUNDING = 1e-9;

/** Capacities are whole numbers. Rounded down, a small raise would never happen. */
function wholeCapacity(
  proposed: number,
  { effective, roundedUp }: CapacityState,
): number {
  // A proposal above the limits is never reached, so it is not done yet.
  if (proposed === roundedUp && proposed <= effective) return effective;
  return proposed > effective
    ? Math.ceil(proposed - ROUNDING)
    : Math.floor(proposed);
}

/**
 * Follows a proposal as far as the rules allow. Lower is allowed at once.
 * Higher has to be asked for during `enterAfter`, and never above the ceiling
 * or, during a cooldown, above nominal. `rejected` says why nothing happened.
 */
export function follow(
  state: CapacityState,
  proposal: CapacityProposal,
  rules: Rules,
  now: number,
): Readonly<{ state: CapacityState; rejected?: CapacityReason }> {
  const calm = { ...state, askingSince: undefined };
  if (proposal.type === "keep") return { state: calm };
  if (proposal.type === "nominal") {
    return {
      state: moveTo(state, rules.nominal, proposal.reason, rules, now),
    };
  }
  const { ceiling, minimum, nominal } = rules;
  const asked = wholeCapacity(proposal.capacity, state);
  const isCooling = now < state.coolingUntil;
  const highest = isCooling ? nominal : ceiling;
  const capacity = Math.min(Math.max(asked, minimum), highest);
  if (capacity === state.effective && asked !== capacity) {
    const rejected =
      asked < capacity
        ? "below-minimum"
        : isCooling
          ? "cooling-down"
          : "above-ceiling";
    return { state: calm, rejected };
  }
  if (capacity <= state.effective) {
    return { state: moveTo(state, capacity, proposal.reason, rules, now) };
  }
  // The first request only starts the count, so one sample is never enough.
  const askingSince = state.askingSince ?? now;
  return now - askingSince < rules.enterAfter
    ? { state: { ...state, askingSince }, rejected: "not-sustained" }
    : {
        state: {
          ...moveTo(state, capacity, proposal.reason, rules, now),
          roundedUp: proposal.capacity,
        },
      };
}

export function phaseOf(
  { coolingUntil, effective }: CapacityState,
  { nominal }: Bounds,
  now: number,
): CapacityPhase {
  if (effective > nominal) return "overclocked";
  if (effective < nominal) return "lowered";
  return now < coolingUntil ? "cooling-down" : "nominal";
}
