import type {
  SynchronizationCapability,
  SynchronizationScope,
} from "../../synchronization/types.js";
import { requireMethod } from "../validate.js";

/** What every shared limit needs to keep working when its backend is lost. */
const ALWAYS = [
  "membership",
  "health-and-degradation",
] as const satisfies readonly SynchronizationCapability[];

/** What each controller needs from a scope that promises an exact limit. */
const FOR_ACCURACY = {
  RateController: [
    "atomic-concurrency-claim",
    "idempotent-identities",
    "leases",
  ],
  GroupedRateController: [
    "atomic-grouped-claim",
    "idempotent-identities",
    "leases",
  ],
  ThroughputController: [
    "atomic-throughput-reservation",
    "authoritative-time",
    "idempotent-identities",
    "configuration-epoch",
  ],
} as const satisfies Record<string, readonly SynchronizationCapability[]>;

/** Throws unless the scope is complete and declares everything this controller needs. */
export function readScope(
  utility: keyof typeof FOR_ACCURACY,
  scope: SynchronizationScope | undefined,
): SynchronizationScope | undefined {
  if (scope === undefined) return undefined;
  if (typeof scope !== "object" || scope === null) {
    throw new TypeError(
      'synchronization must be a scope, such as provider.scope("payments").',
    );
  }
  for (const method of [
    "claim",
    "release",
    "forgetRule",
    "snapshot",
    "onChange",
  ] as const) {
    requireMethod("synchronization", scope, method);
  }
  const { capabilities, mode, name } = scope;
  if (mode !== "accurate" && mode !== "loose" && mode !== "in-process") {
    throw new TypeError(
      `synchronization.mode must be "accurate", "loose" or "in-process". Received ${String(mode)}.`,
    );
  }
  if (typeof capabilities?.has !== "function") {
    throw new TypeError("synchronization.capabilities must be a Set.");
  }
  const required: readonly SynchronizationCapability[] =
    mode === "accurate" ? [...ALWAYS, ...FOR_ACCURACY[utility]] : ALWAYS;
  const missing = required.filter((it) => !capabilities.has(it));
  if (missing.length > 0) {
    throw new TypeError(
      `${utility} cannot use the ${mode} synchronization scope "${name}", because it does not declare: ${missing.join(", ")}.`,
    );
  }
  return scope;
}
