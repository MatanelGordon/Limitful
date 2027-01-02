import {
  type Clock,
  type Duration,
  type LimitfulPromise,
  milliseconds,
  seconds,
  type SynchronizationCloseError,
  type SynchronizationEvent,
  type SynchronizationHealth,
  systemClock,
} from "limitful";
import type { RedisAdapter } from "./adapter.js";
import { SCOPE_SEGMENT } from "./internal/keys.js";
import { Membership } from "./internal/membership.js";
import {
  requireDuration,
  requireMethod,
  requireOptionalFunction,
  requireText,
} from "./internal/validate.js";

export type RedisHealthcheckOptions = Readonly<{
  /** Connects to the Redis client of your application. */
  adapter: RedisAdapter;
  /**
   * Starts every Redis key. Processes with the same prefix share their limits
   * and count each other. Defaults to `"limitful"`.
   */
  keyPrefix?: string | undefined;
  /**
   * Names this process in events. A random part is added at every start, so a
   * host name is fine. Defaults to only the random part.
   */
  instanceId?: string | undefined;
  /** How often this process reports that it is alive. Defaults to 10 seconds. */
  heartbeatEvery?: Duration | undefined;
  /**
   * After this much silence a process counts as dead, and its claims are
   * removed. It must be more than twice `heartbeatEvery`. Defaults to 45 seconds.
   */
  staleAfter?: Duration | undefined;
  /** A Redis call that takes longer means that Redis is down. Defaults to 500 ms. */
  backendTimeout?: Duration | undefined;
  clock?: Clock | undefined;
  /** Receives what an event listener throws. */
  onListenerError?: ((error: unknown) => void) | undefined;
}>;

export type RedisCloseError = SynchronizationCloseError;

export type RedisHealthEvent =
  | SynchronizationEvent
  /** A process joined, left or was removed. */
  | Readonly<{
      type: "instances-changed";
      occurredAt: number;
      instances: number;
    }>;

export type RedisHealthSnapshot = Readonly<{
  state: "open" | "closed";
  health: SynchronizationHealth;
  /** This process, as other processes see it. */
  instanceId: string;
  /** Live processes, including this one. Undefined before the first heartbeat. */
  instances: number | undefined;
}>;

/**
 * Keeps this process in the list of live processes, and removes dead ones.
 * Create one per process and share it between synchronizers.
 */
export interface RedisHealthcheck {
  snapshot(): RedisHealthSnapshot;
  /** Observes events synchronously and in order. Returns an unsubscribe function. */
  subscribe(listener: (event: RedisHealthEvent) => void): () => void;
  /** Leaves the list of live processes. Close the synchronizers first. Safe to repeat. */
  close(): LimitfulPromise<void, RedisCloseError>;
}

/**
 * Creates the healthcheck that several synchronizers of one process share.
 *
 * It sends nothing until the first claim.
 */
export function createRedisHealthcheck(
  options: RedisHealthcheckOptions,
): RedisHealthcheck {
  return createMembership(options);
}

export function createMembership(options: RedisHealthcheckOptions): Membership {
  const {
    adapter,
    clock = systemClock,
    keyPrefix = "limitful",
    instanceId,
    onListenerError,
  } = options;
  requireMethod("adapter", adapter, "execute");
  requireMethod("clock", clock, "now");
  requireMethod("clock", clock, "setTimer");
  requireOptionalFunction("onListenerError", onListenerError);
  if (/[{}]/.test(requireText("keyPrefix", keyPrefix))) {
    throw new TypeError(
      `keyPrefix must not contain braces, because they decide the cluster slot. Received ${keyPrefix}.`,
    );
  }
  if (keyPrefix.split(":").includes(SCOPE_SEGMENT)) {
    throw new TypeError(
      `keyPrefix must not contain "${SCOPE_SEGMENT}", because its keys could be those of another prefix. Received ${keyPrefix}.`,
    );
  }
  const heartbeatEvery = requireDuration(
    "heartbeatEvery",
    options.heartbeatEvery ?? seconds(10),
  );
  const staleAfter = requireDuration(
    "staleAfter",
    options.staleAfter ?? seconds(45),
  );
  if (staleAfter <= 2 * heartbeatEvery) {
    throw new RangeError(
      `staleAfter must be more than twice heartbeatEvery (${heartbeatEvery} ms), so that one missed heartbeat does not remove a live process. Received ${staleAfter} ms.`,
    );
  }
  const unique = crypto.randomUUID();
  return new Membership({
    connection: {
      adapter,
      clock,
      timeout: requireDuration(
        "backendTimeout",
        options.backendTimeout ?? milliseconds(500),
      ),
    },
    keyPrefix,
    instanceId:
      instanceId === undefined
        ? unique
        : `${requireText("instanceId", instanceId)}:${unique}`,
    heartbeatEvery,
    staleAfter,
    onListenerError,
  });
}
