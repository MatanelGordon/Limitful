import type {
  SynchronizationCapability,
  SynchronizationScope,
} from "../../synchronization/types.js";
import { requireMethod } from "../validate.js";
import { ignoreRejection } from "../user-values.js";

/** What every shared limit needs to keep working when its backend is lost. */
const ALWAYS = [
  "membership",
  "health-and-degradation",
] as const satisfies readonly SynchronizationCapability[];

/** What each kind of limit needs from a scope that promises to be exact. */
const FOR_ACCURACY = {
  rate: ["atomic-concurrency-claim", "idempotent-identities", "leases"],
  grouped: ["atomic-grouped-claim", "idempotent-identities", "leases"],
  throughput: [
    "atomic-throughput-reservation",
    "authoritative-time",
    "idempotent-identities",
    "configuration-epoch",
  ],
} as const satisfies Record<string, readonly SynchronizationCapability[]>;

/** Who wants to use a scope, and what for. */
export type ScopeUser = Readonly<{
  /** The utility, as messages name it. */
  name: string;
  limit: keyof typeof FOR_ACCURACY;
  /** Where the options are, such as `configureGroup[0].config.`. */
  path?: string;
}>;

/** Throws unless the scope is complete and declares everything this limit needs. */
export function readScope(
  { limit, name: utility, path = "" }: ScopeUser,
  scope: SynchronizationScope | undefined,
): SynchronizationScope | undefined {
  if (scope === undefined) return undefined;
  if (typeof scope !== "object" || scope === null) {
    throw new TypeError(
      `${path}synchronization must be a scope, such as provider.scope("payments").`,
    );
  }
  for (const method of [
    "claim",
    "release",
    "forgetRule",
    "snapshot",
    "onChange",
  ] as const) {
    requireMethod(`${path}synchronization`, scope, method);
  }
  const { capabilities, mode, name } = scope;
  if (mode !== "accurate" && mode !== "loose" && mode !== "in-process") {
    throw new TypeError(
      `${path}synchronization.mode must be "accurate", "loose" or "in-process". Received ${String(mode)}.`,
    );
  }
  if (typeof capabilities?.has !== "function") {
    throw new TypeError(`${path}synchronization.capabilities must be a Set.`);
  }
  const required: readonly SynchronizationCapability[] =
    mode === "accurate" ? [...ALWAYS, ...FOR_ACCURACY[limit]] : ALWAYS;
  const missing = required.filter((it) => {
    // Only `true` declares it: D-150 does not let a doubt pass.
    const has: unknown = ignoreRejection(capabilities.has(it));
    return has !== true;
  });
  if (missing.length > 0) {
    throw new TypeError(
      `${path === "" ? "" : `${path}synchronization: `}${utility} cannot use the ${mode} synchronization scope "${name}", because it does not declare: ${missing.join(", ")}.`,
    );
  }
  return scope;
}
