import {
  createMembership,
  type RedisHealthcheck,
  type RedisHealthcheckOptions,
} from "../healthcheck.js";
import { Membership } from "./membership.js";
import { requirePositiveInteger } from "./validate.js";

/** What a process does while Redis is away. */
export type OutageOptions = Readonly<{
  /**
   * `frozen` keeps dividing limits by the last known number of processes. The
   * share never grows before Redis is back. It is the only policy for now.
   */
  membership?: "frozen" | undefined;
  /**
   * The limit for a process that started during the outage, and so has never
   * seen its peers. Defaults to the limit of the controller.
   */
  startupLocalShare?: number | undefined;
}>;

export type OwnedHealthcheck = RedisHealthcheckOptions &
  Readonly<{ healthcheck?: undefined }>;

export type SharedHealthcheck = Readonly<{
  /** A healthcheck that other synchronizers of this process use too. Close it last. */
  healthcheck: RedisHealthcheck;
}>;

export type ResolvedMembership = Readonly<{
  membership: Membership;
  /** The synchronizer created it, so it also closes it. */
  isOwned: boolean;
}>;

export function readMembership(
  options: OwnedHealthcheck | SharedHealthcheck,
): ResolvedMembership {
  const { healthcheck } = options;
  if (healthcheck === undefined) {
    return {
      membership: createMembership(options),
      isOwned: true,
    };
  }
  if (!(healthcheck instanceof Membership)) {
    throw new TypeError(
      "healthcheck must come from createRedisHealthcheck() of the same copy of @limitful/redis.",
    );
  }
  const unused = HEALTHCHECK_ONLY.find(
    (name) => (options as Partial<Record<string, unknown>>)[name] !== undefined,
  );
  if (unused !== undefined) {
    throw new TypeError(
      `${unused} belongs to createRedisHealthcheck() when a healthcheck is given.`,
    );
  }
  return { membership: healthcheck, isOwned: false };
}

const HEALTHCHECK_ONLY = [
  "keyPrefix",
  "instanceId",
  "heartbeatEvery",
  "staleAfter",
  "clock",
] as const;

/** Divides a limit by the processes that share it. */
export function readShare(
  outage: OutageOptions = {},
  instances: () => number | undefined,
): (limit: number) => number {
  const { membership = "frozen", startupLocalShare } = outage;
  if (membership !== "frozen") {
    throw new TypeError(
      `outage.membership must be "frozen". Received ${String(membership)}.`,
    );
  }
  if (startupLocalShare !== undefined) {
    requirePositiveInteger("outage.startupLocalShare", startupLocalShare);
  }
  return (limit) => {
    const count = instances();
    return count === undefined
      ? Math.min(limit, startupLocalShare ?? limit)
      : limit / count;
  };
}
