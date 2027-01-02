import type {
  ClaimDecision,
  Duration,
  GrantedClaim,
  SynchronizationClaim,
  SynchronizationScope,
  ThroughputRule,
} from "limitful";
import { valueOf } from "../../../main/test/support/synchronization-conformance.js";

export const ms = (value: number): Duration => value as Duration;

const { signal } = new AbortController();
let reservations = 0;

/** An identity that no other claim of the test run has. */
const nextIdentity = () => {
  const reservation = ++reservations;
  return {
    controllerId: "controller",
    jobId: `job-${reservation}`,
    reservation,
  };
};

export const concurrency = (limit: number): SynchronizationClaim => ({
  type: "concurrency",
  identity: nextIdentity(),
  limit,
});

export const grouped = (
  group: string,
  limit: number,
  globalLimit?: number,
): SynchronizationClaim => ({
  type: "grouped-concurrency",
  identity: nextIdentity(),
  group,
  limit,
  ...(globalLimit === undefined ? {} : { globalLimit }),
});

export const slidingRule = (limit: number, per: number): ThroughputRule => ({
  limit,
  per: ms(per),
  strategy: { type: "sliding-window" },
});

export const throughput = (
  rule: ThroughputRule,
  { controllerId = "controller", cost = 1, epoch = 1 } = {},
): SynchronizationClaim => ({
  type: "throughput",
  identity: { ...nextIdentity(), controllerId },
  cost,
  rule,
  epoch,
});

export const ask = async (
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<ClaimDecision> => valueOf(await scope.claim(request, { signal }));

/** Claims, and expects to be granted. */
export async function take(
  scope: SynchronizationScope,
  request: SynchronizationClaim,
): Promise<GrantedClaim> {
  const decision = await ask(scope, request);
  if (decision.type !== "granted") throw new Error("The claim was denied.");
  return decision.claim;
}

export const giveBack = async (
  scope: SynchronizationScope,
  claim: GrantedClaim,
): Promise<void> => valueOf(await scope.release(claim, { signal }));

/** Claims until the scope denies, and returns what it granted. */
export async function takeAll(
  scope: SynchronizationScope,
  next: () => SynchronizationClaim,
  atMost = 200,
): Promise<GrantedClaim[]> {
  const granted: GrantedClaim[] = [];
  while (granted.length < atMost) {
    const decision = await ask(scope, next());
    if (decision.type !== "granted") break;
    granted.push(decision.claim);
  }
  return granted;
}

/** The item at `index`, which may count from the end. Throws if there is none. */
export function item<T>(list: readonly T[], index: number): T {
  const found = list.at(index);
  if (found === undefined) throw new Error(`There is no item ${index}.`);
  return found;
}
