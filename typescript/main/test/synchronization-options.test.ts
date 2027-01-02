import { describe, expect, it } from "vitest";
import {
  createInMemorySynchronization,
  createRateController,
  createThroughputController,
  minutes,
  type SynchronizationCapability,
  type SynchronizationScope,
} from "../src/index.js";
import { ALL_CAPABILITIES, ScriptedScope } from "./support/scripted-scope.js";
import { createGrouped, setupThroughput } from "./support/synchronized.js";

const without = (...names: SynchronizationCapability[]) => {
  const scope = new ScriptedScope();
  scope.capabilities = new Set(
    ALL_CAPABILITIES.filter((it) => !names.includes(it)),
  );
  return scope;
};

describe("configuration", () => {
  const creators = {
    RateController: (synchronization: SynchronizationScope) =>
      createRateController({ concurrency: 1, synchronization }),
    GroupedRateController: createGrouped,
    ThroughputController: (synchronization: SynchronizationScope) =>
      createThroughputController({
        limit: 1,
        per: minutes(1),
        strategy: { type: "fixed-window" },
        synchronization,
      }),
  };
  const required = [
    ["RateController", "atomic-concurrency-claim"],
    ["RateController", "idempotent-identities"],
    ["RateController", "leases"],
    ["GroupedRateController", "atomic-grouped-claim"],
    ["GroupedRateController", "idempotent-identities"],
    ["GroupedRateController", "leases"],
    ["ThroughputController", "atomic-throughput-reservation"],
    ["ThroughputController", "authoritative-time"],
    ["ThroughputController", "idempotent-identities"],
    ["ThroughputController", "configuration-epoch"],
  ] as const;

  // SP-003, SP-004, SP-013, SP-014
  it.each(required)("%s refuses an accurate scope without %s", (name, it_) => {
    const scope = without(it_);
    expect(() => creators[name](scope)).toThrow(
      new RegExp(`${name} .*"scripted".*does not declare: ${it_}\\.`),
    );
    expect(scope.listeners).toBe(0);
  });

  // SP-020
  it.each(["accurate", "loose", "in-process"] as const)(
    "needs membership and health from a scope that is %s",
    (mode) => {
      const scope = without("membership", "health-and-degradation");
      scope.mode = mode;
      for (const create of Object.values(creators)) {
        expect(() => create(scope)).toThrow(
          /membership, health-and-degradation/,
        );
      }
    },
  );

  // A loose scope needs nothing else
  it("asks nothing more of a loose scope", () => {
    const scope = new ScriptedScope();
    scope.mode = "loose";
    scope.capabilities = new Set(["membership", "health-and-degradation"]);
    for (const create of Object.values(creators)) {
      expect(() => create(scope)).not.toThrow();
    }
  });

  // SP-005
  it("does not count a conditional capability", () => {
    const scope = without("atomic-concurrency-claim");
    scope.capabilities = new Set([
      ...scope.capabilities,
      "atomic-concurrency-claim-except-failover" as SynchronizationCapability,
    ]);
    expect(() => creators.RateController(scope)).toThrow(
      /does not declare: atomic-concurrency-claim/,
    );
  });

  it.each([
    [null, /must be a scope/],
    ["payments", /must be a scope/],
    [createInMemorySynchronization(), /synchronization\.claim/],
    [Object.assign(new ScriptedScope(), { mode: "exact" }), /mode must be/],
    [
      Object.assign(new ScriptedScope(), { capabilities: ["leases"] }),
      /must be a Set/,
    ],
  ])("refuses %s as a scope", (scope, message) => {
    expect(() => creators.RateController(scope as never)).toThrow(message);
  });

  it("refuses a manual quota, which nothing could fill up", async () => {
    const quota = { type: "manual", capacity: 5, initialCredits: 5 } as const;
    expect(() => setupThroughput({ quota })).toThrow(/adjustQuota/);
    const { controller } = setupThroughput();
    const updated = await controller.update({
      limit: 2,
      per: minutes(1),
      strategy: { type: "sliding-window" },
      quota,
    });
    expect(updated).toMatchObject({
      ok: false,
      error: { type: "invalid-update" },
    });
  });
});
