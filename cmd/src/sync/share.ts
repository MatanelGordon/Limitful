// Pure helpers that divide a limit across the live machines. The loose mode and the outage fallback
// both use them (docs/subsystems/redis-synchronization.md "LooseRedisSynchronization", "Outage behavior").
//
// Choices recorded here, because the docs leave the integer remainder open:
// - each machine gets `floor(limit / n)`, and the first `limit mod n` machines in sorted name order
//   get one more, so the shares add up to exactly `limit` whenever `n <= limit`;
// - a share is never below 1, so with more machines than the limit the total briefly exceeds it.

import type { Limits, RateWindow } from './types.js';

/** The name of one process in a sync: `<machine>/<instance>`. A `/` in the machine name would make it ambiguous. */
export function memberName(machine: string, instance: string): string {
  return `${machine.replaceAll('/', '_')}/${instance}`;
}

/** The machine part of a member name (every instance on one PC counts as that PC in `status`). */
export function machineOf(member: string): string {
  const slash = member.indexOf('/');
  return slash < 0 ? member : member.slice(0, slash);
}

function sortedWithSelf(members: readonly string[], self: string): string[] {
  const all = new Set(members);
  all.add(self);
  return [...all].sort();
}

function shareOf(limit: number, sorted: readonly string[], self: string): number {
  const n = sorted.length;
  const rank = sorted.indexOf(self);
  return Math.floor(limit / n) + (rank < limit % n ? 1 : 0);
}

/** This machine's part of `limit`. A sample that lacks `self` still counts it. */
export function divideLimit(limit: number, members: readonly string[], self: string): number {
  return Math.max(1, shareOf(limit, sortedWithSelf(members, self), self));
}

/**
 * This machine's part of a start rate. The window is kept; when the share would be less than one per
 * window the window is lengthened instead, so the total rate stays `count / perMs`.
 */
export function divideRate(rate: RateWindow, members: readonly string[], self: string): RateWindow {
  const sorted = sortedWithSelf(members, self);
  if (rate.count >= sorted.length) {
    return { count: shareOf(rate.count, sorted, self), perMs: rate.perMs };
  }
  // Fewer starts per window than machines: every machine gets one start per (longer) window.
  return { count: 1, perMs: Math.ceil((rate.perMs * sorted.length) / rate.count) };
}

export interface LimitInput {
  readonly limits: Limits;
  readonly rate?: RateWindow;
}

/** The limits this machine may use, given the live members. */
export function effectiveLimits(
  input: LimitInput,
  members: readonly string[],
  self: string,
): { readonly limits: Limits; readonly rate?: RateWindow } {
  const limits: Limits = {
    global: divideLimit(input.limits.global, members, self),
    ...(input.limits.group !== undefined
      ? { group: divideLimit(input.limits.group, members, self) }
      : {}),
  };
  return {
    limits,
    ...(input.rate !== undefined ? { rate: divideRate(input.rate, members, self) } : {}),
  };
}

/**
 * Membership while the backend is unreachable ("frozen", D-084): the last sample is the baseline,
 * newly seen members add no capacity, and a removal can only shrink the share.
 */
export function freezeMembers(baseline: readonly string[], observed: readonly string[]): string[] {
  const seen = new Set(observed);
  return baseline.filter((name) => seen.has(name));
}
