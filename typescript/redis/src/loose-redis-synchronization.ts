import {
  createInMemorySynchronization,
  type Duration,
  type LimitfulPromise,
  minutes,
  type SynchronizationCapability,
  type SynchronizationCloseError,
  type SynchronizationProvider,
} from "limitful";
import type { RedisHealthcheckOptions } from "./healthcheck.js";
import { LooseScopes } from "./internal/loose-scopes.js";
import { createProvider } from "./internal/provider.js";
import {
  type OutageOptions,
  type OwnedHealthcheck,
  readMembership,
  readShare,
  rejectOptions,
  type SharedHealthcheck,
} from "./internal/provider-options.js";
import {
  requireDuration,
  requireOptionalFunction,
} from "./internal/validate.js";

/** Shares approximate limits: each process enforces its own part. */
export interface LooseRedisSynchronization extends SynchronizationProvider {
  readonly mode: "loose";
  close(): LimitfulPromise<void, SynchronizationCloseError>;
}

type LooseOptions = Readonly<{
  /**
   * How often a lower number of live processes is taken over. A higher one
   * counts from the next heartbeat. Defaults to 1 minute.
   */
  resampleEvery?: Duration | undefined;
  outage?: OutageOptions | undefined;
}>;

/** Either a shared `healthcheck`, or the options to create one just for this synchronizer. */
export type LooseRedisSynchronizationOptions = LooseOptions &
  (
    | OwnedHealthcheck
    | (SharedHealthcheck & Pick<RedisHealthcheckOptions, "onListenerError">)
  );

const CAPABILITIES: ReadonlySet<SynchronizationCapability> = new Set([
  "membership",
  "health-and-degradation",
]);

/**
 * Creates a synchronizer that divides every limit by the number of live
 * processes with the same key prefix. Starts cost no Redis call, only the
 * heartbeat does.
 *
 * The total can exceed a limit for a while after processes join or leave, and
 * as long as there are more processes than the limit allows tasks.
 */
export function createLooseRedisSynchronization(
  options: LooseRedisSynchronizationOptions,
): LooseRedisSynchronization {
  rejectOptions(options, ["recheckEvery"], "createRedisSynchronization()");
  const { onListenerError } = options;
  const resampleEvery = requireDuration(
    "resampleEvery",
    options.resampleEvery ?? minutes(1),
  );
  requireOptionalFunction("onListenerError", onListenerError);
  const { membership, isOwned } = readMembership(options, [
    "adapter",
    "backendTimeout",
  ]);
  const share = readShare(options.outage, () => scopes.instances);
  const scopes: LooseScopes = new LooseScopes(
    membership,
    createInMemorySynchronization({
      clock: membership.connection.clock,
      share,
    }),
    resampleEvery,
  );

  return createProvider({
    mode: "loose",
    capabilities: CAPABILITIES,
    membership,
    isOwned,
    onListenerError,
    instances: () => scopes.instances,
    claim: (name, request) => scopes.claim(name, request),
    release: (name, claim) => scopes.release(name, claim),
    forgetRule: (name, controllerId) => scopes.forgetRule(name, controllerId),
    onChange: (name, listener) => scopes.onChange(name, listener),
    // The heartbeat itself is all that Redis has to know.
    synchronize: () => Promise.resolve(),
    healthChanged: () => scopes.healthChanged(),
    close: () => scopes.close(),
  });
}
