import { systemClock } from "../clock.js";
import { LocalLimit } from "../internal/synchronization/local-limit.js";
import { requireFunction, requireMethod } from "../internal/validate.js";
import { fail, settledResult, succeed } from "../result.js";
import type {
  ClaimDecision,
  CoordinatedSnapshot,
  InMemoryScope,
  InMemorySynchronization,
  InMemorySynchronizationOptions,
  SynchronizationCapability,
  SynchronizationError,
} from "./types.js";

// No leases: nothing here can outlive the process that owns it.
const CAPABILITIES: ReadonlySet<SynchronizationCapability> = new Set([
  "membership",
  "atomic-concurrency-claim",
  "atomic-grouped-claim",
  "atomic-throughput-reservation",
  "idempotent-identities",
  "authoritative-time",
  "configuration-epoch",
  "health-and-degradation",
]);

/** Scopes that may exist before unused ones are looked for. */
const FIRST_SWEEP = 64;

const closedError: SynchronizationError = Object.freeze({
  type: "synchronization-closed",
});

/**
 * Creates limits that several controllers of this process share by name.
 *
 * It needs no backend and knows nothing of other processes. Omit
 * `synchronization` instead if only one controller uses the limit.
 *
 * Close it after its controllers. Once it is closed, each controller that is
 * still open enforces the whole limit on its own.
 */
export function createInMemorySynchronization(
  options: InMemorySynchronizationOptions = {},
): InMemorySynchronization {
  const { clock = systemClock, share = (limit) => limit } = options;
  requireMethod("clock", clock, "now");
  requireFunction("share", share);

  const limits = new Map<string, LocalLimit>();
  let sweepAt = FIRST_SWEEP;
  let isClosed = false;

  const limitOf = (name: string): LocalLimit => {
    const known = limits.get(name);
    if (known !== undefined) return known;
    if (limits.size >= sweepAt) {
      const now = clock.now();
      for (const [other, limit] of limits) {
        if (limit.isIdle(now)) limits.delete(other);
      }
      sweepAt = Math.max(FIRST_SWEEP, limits.size * 2);
    }
    const limit = new LocalLimit(share);
    limits.set(name, limit);
    return limit;
  };

  const snapshot = (): CoordinatedSnapshot =>
    Object.freeze({
      type: "coordinated",
      mode: "in-process",
      // Without the provider, each controller enforces the limit on its own.
      health: isClosed ? "degraded" : "healthy",
      instances: 1,
    });

  const scope = (name: string): InMemoryScope => {
    if (typeof name !== "string" || name === "") {
      throw new TypeError("A scope needs a name that is not empty.");
    }
    return Object.freeze<InMemoryScope>({
      name,
      mode: "in-process",
      capabilities: CAPABILITIES,
      claim: (request) => {
        if (isClosed) return settledResult(fail(closedError));
        let decision: ClaimDecision;
        try {
          decision = limitOf(name).claim(request, clock.now());
        } catch (cause) {
          return settledResult(fail({ type: "synchronization-failed", cause }));
        }
        return settledResult(succeed(decision));
      },
      release: (claim) => {
        limits.get(name)?.release(claim);
        return settledResult(succeed(undefined));
      },
      adopt: (claim) => {
        if (!isClosed) limitOf(name).adopt(claim, clock.now());
      },
      forgetRule: (controllerId) => {
        if (!isClosed) limitOf(name).forgetRule(controllerId, clock.now());
      },
      snapshot,
      onChange: (listener) => limitOf(name).onChange(listener),
    });
  };

  return Object.freeze<InMemorySynchronization>({
    mode: "in-process",
    capabilities: CAPABILITIES,
    scope,
    snapshot: () => {
      const { health, instances, mode } = snapshot();
      const state = isClosed ? "closed" : "open";
      return Object.freeze({ state, mode, health, instances });
    },
    shareChanged: () => {
      for (const limit of Array.from(limits.values())) limit.signal();
    },
    subscribe: (listener) => {
      requireFunction("listener", listener);
      // There is no backend to lose and no peer to evict, so nothing ever happens.
      return () => {};
    },
    close: () => {
      if (!isClosed) {
        isClosed = true;
        const open = Array.from(limits.values());
        limits.clear();
        // Whoever waits for a signal has to learn that none will come.
        for (const limit of open) limit.signal();
      }
      return settledResult(succeed(undefined));
    },
  });
}
