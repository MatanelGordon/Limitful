// Compile-time checks. `npm run typecheck` runs them; nothing here is executed.
import {
  createRateController,
  type SynchronizationCapability,
  type SynchronizationProvider,
  type SynchronizationScope,
} from "../../src/index.js";

/** Everything a scope needs, written by hand with plain results and no casts. */
class TableScope implements SynchronizationScope {
  readonly name = "table";
  readonly mode = "accurate";
  readonly capabilities: ReadonlySet<SynchronizationCapability> = new Set([
    "membership",
    "health-and-degradation",
    "atomic-concurrency-claim",
    "idempotent-identities",
    "leases",
  ] as const);
  readonly #held = new Set<string>();

  claim: SynchronizationScope["claim"] = async (request) => {
    if (request.type !== "concurrency") {
      const cause = new Error("Only concurrency is supported.");
      return { ok: false, error: { type: "synchronization-failed", cause } };
    }
    if (this.#held.size >= request.limit) {
      const retry = { type: "when-signalled" } as const;
      return { ok: true, value: { type: "denied", retry } };
    }
    this.#held.add(request.identity.controllerId);
    return {
      ok: true,
      value: { type: "granted", claim: { request, coordinated: true } },
    };
  };

  async release() {
    return { ok: true, value: undefined } as const;
  }

  forgetRule() {}

  snapshot() {
    return {
      type: "coordinated",
      mode: this.mode,
      health: "healthy",
      instances: 1,
    } as const;
  }

  onChange() {
    return () => {};
  }
}

createRateController({ concurrency: 1, synchronization: new TableScope() });

/** The same for a provider, whose `close` needs nothing that Limitful creates. */
export const provider: SynchronizationProvider = {
  mode: "accurate",
  capabilities: new TableScope().capabilities,
  scope: () => new TableScope(),
  snapshot: () => ({
    state: "open",
    mode: "accurate",
    health: "healthy",
    instances: 1,
  }),
  subscribe: () => () => {},
  close: async () => ({
    ok: false,
    error: { type: "synchronization-close-failed", cause: "no connection" },
  }),
};

// A promise of anything else is not an answer.
// @ts-expect-error A claim resolves to a result with a decision.
export const wrong: SynchronizationScope["claim"] = async () => ({ ok: true });
