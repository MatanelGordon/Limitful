import type { AdaptiveCapacityPolicy } from "../adaptive-capacity.js";
import type { SynchronizationScope } from "../synchronization/types.js";
import { type CheckedPolicy, readPolicy } from "./adaptive/settings.js";
import { readScope, type ScopeUser } from "./synchronization/read-scope.js";

/** What moves or shares a limit. Never both. */
export type Connection = Readonly<{
  scope: SynchronizationScope | undefined;
  policy: CheckedPolicy | undefined;
}>;

/**
 * Checks `adaptive` and `synchronization` of a limit that is never above
 * `ceiling`. Runs the policy's own check.
 */
export function readConnection(
  options: Readonly<{
    adaptive?: AdaptiveCapacityPolicy | undefined;
    synchronization?: SynchronizationScope | undefined;
  }>,
  ceiling: number,
  user: ScopeUser,
): Connection {
  const { adaptive, synchronization } = options;
  const { path = "" } = user;
  // Processes that share a limit would each raise it on their own.
  if (adaptive !== undefined && synchronization !== undefined) {
    throw new TypeError(
      `${path}adaptive cannot be combined with synchronization: every process would adapt the shared limit on its own.`,
    );
  }
  return {
    scope: readScope(user, synchronization),
    policy:
      adaptive === undefined ? undefined : readPolicy(adaptive, ceiling, path),
  };
}
