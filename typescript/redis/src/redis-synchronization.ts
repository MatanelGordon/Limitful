import {
  createInMemorySynchronization,
  type Duration,
  type LimitfulPromise,
  milliseconds,
  type SynchronizationCapability,
  type SynchronizationCloseError,
  type SynchronizationProvider,
} from "limitful";
import type { RedisAdapter } from "./adapter.js";
import type { RedisHealthcheckOptions } from "./healthcheck.js";
import { AccurateScope } from "./internal/accurate-scope.js";
import { forEachFew } from "./internal/for-each-few.js";
import { createProvider } from "./internal/provider.js";
import {
  type OutageOptions,
  type OwnedHealthcheck,
  readMembership,
  readShare,
  rejectOptions,
  type SharedHealthcheck,
} from "./internal/provider-options.js";
import { ScopeMap } from "./internal/scope-map.js";
import {
  requireDuration,
  requireMethod,
  requireOptionalFunction,
} from "./internal/validate.js";

/** Shares exact limits: Redis grants every start. */
export interface RedisSynchronization extends SynchronizationProvider {
  readonly mode: "accurate";
  close(): LimitfulPromise<void, SynchronizationCloseError>;
}

type AccurateOptions = Readonly<{
  /**
   * How long a job waits before it asks again when the concurrency limit is
   * used up by other processes. Lower starts sooner and sends more commands.
   * Defaults to 100 ms.
   */
  recheckEvery?: Duration | undefined;
  outage?: OutageOptions | undefined;
}>;

type SharedConnection = Pick<
  RedisHealthcheckOptions,
  "backendTimeout" | "onListenerError"
> &
  Readonly<{
    /** Uses another connection for claims than the healthcheck does. */
    adapter?: RedisAdapter | undefined;
  }>;

/** Either a shared `healthcheck`, or the options to create one just for this synchronizer. */
export type RedisSynchronizationOptions = AccurateOptions &
  (OwnedHealthcheck | (SharedHealthcheck & SharedConnection));

const CAPABILITIES: ReadonlySet<SynchronizationCapability> = new Set([
  "membership",
  "atomic-concurrency-claim",
  "atomic-grouped-claim",
  "atomic-throughput-reservation",
  "leases",
  "idempotent-identities",
  "authoritative-time",
  "configuration-epoch",
  "health-and-degradation",
]);

/**
 * Creates a synchronizer that keeps limits exactly across all processes with
 * the same key prefix. Every start costs one Redis call, and a release another.
 *
 * While Redis is away, each process continues on its share of every limit.
 */
export function createRedisSynchronization(
  options: RedisSynchronizationOptions,
): RedisSynchronization {
  rejectOptions(
    options,
    ["resampleEvery"],
    "createLooseRedisSynchronization()",
  );
  const { backendTimeout, onListenerError } = options;
  const recheckEvery = requireDuration(
    "recheckEvery",
    options.recheckEvery ?? milliseconds(100),
  );
  const { membership, isOwned } = readMembership(options);
  const { adapter = membership.connection.adapter } = options;
  requireMethod("adapter", adapter, "execute");
  requireOptionalFunction("onListenerError", onListenerError);
  const timeout =
    backendTimeout === undefined
      ? membership.connection.timeout
      : requireDuration("backendTimeout", backendTimeout);

  const local = createInMemorySynchronization({
    clock: membership.connection.clock,
    share: readShare(options.outage, () => membership.instances),
  });
  const scopes = new ScopeMap(
    (name) =>
      new AccurateScope({
        name,
        membership,
        adapter,
        timeout,
        recheckEvery,
        local: local.scope(name),
      }),
  );

  return createProvider({
    mode: "accurate",
    capabilities: CAPABILITIES,
    membership,
    isOwned,
    onListenerError,
    instances: () => membership.instances,
    claim: (name, request) => scopes.get(name).claim(request),
    release: async (name, claim) => scopes.get(name).release(claim),
    forgetRule: (name, controllerId) =>
      scopes.get(name).forgetRule(controllerId),
    onChange: (name, listener) => scopes.get(name).onChange(listener),
    synchronize: async (isStopped) => {
      const { generation } = membership;
      // A loss is reported at once, and not when every scope has had its turn.
      const lost = (cause: unknown) => {
        membership.lost(cause, generation);
        throw cause;
      };
      await forEachFew(
        scopes.all(),
        (scope) => scope.synchronize().catch(lost),
        isStopped,
      );
    },
    healthChanged: () => {
      const all = scopes.all();
      for (const scope of all) scope.healthChanged();
      void forEachFew(all, (scope) => scope.catchUp());
    },
    close: () => closeScopes(scopes.all()),
  });
}

/** After this many scopes could not count their starts, no further one tries. */
const GIVE_UP_AFTER = 32;

/** Counts what Redis has not heard of, then gives back every claim. */
async function closeScopes(all: readonly AccurateScope[]): Promise<void> {
  // At once, also for those whose turn to count comes later.
  for (const scope of all) scope.shut();
  let failures = 0;
  const count = (scope: AccurateScope) =>
    scope.countAtClose().catch((cause: unknown) => {
      failures++;
      throw cause;
    });
  try {
    // A few at a time, like a recovery, so that no call is late only because
    // of the others. A Redis that keeps failing is given up, so this ends.
    await forEachFew(
      all.filter((scope) => scope.hasUncounted),
      count,
      () => failures >= GIVE_UP_AFTER,
    );
  } finally {
    // All at once, so that giving back takes no longer with more scopes.
    await settleAll(all.map((scope) => scope.close()));
  }
}

/** Waits for all of them, and then rejects if one did. */
async function settleAll(work: readonly Promise<void>[]): Promise<void> {
  for (const outcome of await Promise.allSettled(work)) {
    if (outcome.status === "rejected") throw outcome.reason;
  }
}
