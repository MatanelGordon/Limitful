// The admission decision a machine makes on its own: what a loose sync and a degraded accurate sync
// grant from this machine's share of the limits. Pure: the caller keeps the state.

import { effectiveLimits } from './share.js';
import type { AcquireRequest, AcquireResult } from './types.js';

export interface LocalClaim {
  readonly claimId: string;
  readonly group?: string;
}

export interface LocalState {
  /** The claims this process holds now. */
  readonly running: ReadonlyMap<string, LocalClaim>;
  /** When recent starts happened (this process's clock), for the start rate. */
  readonly starts: readonly number[];
}

export function decideLocal(
  state: LocalState,
  request: AcquireRequest,
  members: readonly string[],
  self: string,
  now: number,
  denyRetryMs: number,
): AcquireResult {
  if (state.running.has(request.claimId)) return { granted: true };
  const share = effectiveLimits(request, members, self);

  if (state.running.size >= share.limits.global)
    return { granted: false, retryAfterMs: denyRetryMs };

  if (request.group !== undefined && share.limits.group !== undefined) {
    let inGroup = 0;
    for (const claim of state.running.values()) if (claim.group === request.group) inGroup += 1;
    if (inGroup >= share.limits.group) return { granted: false, retryAfterMs: denyRetryMs };
  }

  if (share.rate !== undefined) {
    const recent = state.starts.filter((at) => at > now - (share.rate?.perMs ?? 0));
    if (recent.length >= share.rate.count) {
      const oldest = Math.min(...recent);
      return { granted: false, retryAfterMs: Math.max(1, oldest + share.rate.perMs - now) };
    }
  }
  return { granted: true };
}
