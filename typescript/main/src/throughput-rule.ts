import type { Duration } from "./duration.js";

/** How credits become available over time. There is no default: choose one. */
export type ThroughputStrategy =
  /** Counts credits in back-to-back windows of length `per`. */
  | Readonly<{ type: "fixed-window" }>
  /** Never lets any window of length `per` hold more than `limit` credits. */
  | Readonly<{ type: "sliding-window" }>
  /** Spends stored tokens that refill evenly at `limit` per `per`. */
  | Readonly<{
      type: "token-bucket";
      /** The largest burst, in credits. */
      capacity: number;
      /** Tokens available at creation. Defaults to `capacity`. */
      initialTokens?: number | undefined;
    }>;

/** A stored allowance checked in addition to the strategy. The stricter one wins. */
export type Quota =
  /** Changes only through `adjustQuota()`. */
  | Readonly<{ type: "manual"; capacity: number; initialCredits: number }>
  /** Adds `credits` every `every`, never above `capacity`. */
  | Readonly<{
      type: "refill";
      capacity: number;
      initialCredits: number;
      credits: number;
      every: Duration;
    }>
  /** Starts at `credits` and returns to it every `every`. Unused credits are lost. */
  | Readonly<{
      type: "reset";
      capacity: number;
      credits: number;
      every: Duration;
    }>;

/** The complete time limit of a throughput controller, as plain data. */
export type ThroughputRule = Readonly<{
  limit: number;
  per: Duration;
  strategy: ThroughputStrategy;
  minimumStartSpacing?: Duration | undefined;
  smooth?: boolean | undefined;
  quota?: Quota | undefined;
}>;
