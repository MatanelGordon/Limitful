import type { AdaptiveOutcome } from "../adaptive-capacity.js";
import { Adaptation, type AdaptiveLimit } from "./adaptive/adaptation.js";
import type { Gate } from "./gate.js";
import { Scheduler, type SchedulerOptions } from "./scheduler.js";
import type { ClaimSource } from "./synchronization/claim-desk.js";
import type { OpenReturns } from "./synchronization/claim-returns.js";
import { limitClaims } from "./synchronization/claim-window.js";

/** One limit of any kind, and what enforces it together with its gate. */
export type Limit = Readonly<{
  gate: Gate;
  /** Asks a synchronization scope before every start. */
  claims?:
    | Omit<
        ClaimSource,
        "clock" | "claimantId" | "openReturns" | "lastInstances"
      >
    | undefined;
  /** Lets a policy move the limit. Undefined when the user gave none. */
  adaptive?: AdaptiveLimit | undefined;
  /** The most credits one call may cost. Undefined refuses `cost`. */
  maxCost?: (() => number) | undefined;
  /** Added to the refusal of a call that costs more than `maxCost`. */
  maxCostReason?: (() => string | undefined) | undefined;
  /** When a new limit would allow nothing that this one does not. Left out if that is always so. */
  freshAt?: ((now: number) => number) | undefined;
  /** Left out if the lanes are independent. With a scope, they never are. */
  lanesShareLimit?: boolean;
  announces?: SchedulerOptions["announces"];
  dispatchBatch?: number;
}>;

/** A scheduler, and the adaptation that moves its limit if there is a policy. */
export type Enforced = Readonly<{
  scheduler: Scheduler;
  adaptation: Adaptation | undefined;
  /** When starting over, with no work, would allow nothing that is not allowed now. */
  freshAt: (now: number) => number;
}>;

/** Builds the scheduler that enforces a limit. */
export function enforce(
  limit: Limit,
  options: Omit<
    SchedulerOptions,
    | "gate"
    | "claims"
    | "lanesShareLimit"
    | "announces"
    | "dispatchBatch"
    | "onOutcome"
    | "onQueued"
  > &
    Readonly<{
      /** Who the scope sees. Left out if no other scheduler has the same `controllerId`. */
      claimantId?: string;
      /** Given to schedulers that one owner creates and removes. */
      openReturns?: OpenReturns;
      /** How many processes are known to share the limit, if the scope cannot tell. */
      lastInstances?: number | undefined;
      /** Puts a limit that is shared with other schedulers in front of this one. */
      behind?: ((gate: Gate) => Gate) | undefined;
    }>,
): Enforced {
  const {
    behind = (gate) => gate,
    claimantId = options.controllerId,
    openReturns,
    lastInstances,
    ...rest
  } = options;
  const { adaptive, claims, dispatchBatch } = limit;
  const { clock } = options;
  const adaptation = adaptive && new Adaptation(adaptive, clock);
  const scheduler = new Scheduler({
    ...rest,
    gate: behind(
      claims === undefined
        ? (adaptation?.watch(limit.gate) ?? limit.gate)
        : limitClaims(limit.gate, options.lanes.length),
    ),
    claims: claims && {
      ...claims,
      clock,
      claimantId,
      openReturns,
      lastInstances,
    },
    lanesShareLimit: limit.lanesShareLimit ?? claims !== undefined,
    // A task that ran was routed to its group, so its error is never about routing.
    onOutcome:
      adaptation &&
      ((outcome) => adaptation.observe(outcome as AdaptiveOutcome)),
    onQueued: adaptation && (() => adaptation.onQueued()),
    announces: limit.announces,
    ...(dispatchBatch === undefined ? {} : { dispatchBatch }),
  });
  adaptation?.attach(scheduler);
  return {
    scheduler,
    adaptation,
    freshAt: (now) =>
      Math.max(
        limit.freshAt?.(now) ?? -Infinity,
        scheduler.shareFreshAt(now),
        adaptation?.freshAt(now) ?? -Infinity,
      ),
  };
}
