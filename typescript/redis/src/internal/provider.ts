import type {
  ClaimDecision,
  CoordinatedSnapshot,
  GrantedClaim,
  LimitfulPromise,
  LimitfulResult,
  SynchronizationCapability,
  SynchronizationClaim,
  SynchronizationCloseError,
  SynchronizationError,
  SynchronizationEvent,
  SynchronizationProvider,
  SynchronizationScope,
} from "limitful";
import { callSafely, EventHub } from "./event-hub.js";
import type { Membership } from "./membership.js";
import { fail, succeed, toLimitfulPromise } from "./results.js";
import { requireText } from "./validate.js";

/** What differs between the accurate and the loose synchronizer. */
export type ProviderParts<Mode extends "accurate" | "loose"> = Readonly<{
  mode: Mode;
  capabilities: ReadonlySet<SynchronizationCapability>;
  membership: Membership;
  isOwned: boolean;
  onListenerError: ((error: unknown) => void) | undefined;
  /** The number of processes by which this synchronizer divides. */
  instances: () => number | undefined;
  /** Resolves to undefined once the provider is closed. */
  claim: (
    scope: string,
    request: SynchronizationClaim,
  ) => Promise<ClaimDecision | undefined>;
  release: (scope: string, claim: GrantedClaim) => Promise<void>;
  forgetRule: (scope: string, controllerId: string) => void;
  onChange: (scope: string, listener: () => void) => () => void;
  /** Starts no further work once `isStopped`. */
  synchronize: (isStopped: () => boolean) => Promise<void>;
  healthChanged: () => void;
  /** Gives back all claims. Rejects if Redis could not be told. */
  close: () => Promise<void>;
}>;

/** Builds the public provider: scopes, snapshots, events and an orderly close. */
export function createProvider<Mode extends "accurate" | "loose">(
  parts: ProviderParts<Mode>,
): SynchronizationProvider &
  Readonly<{
    mode: Mode;
    close: () => LimitfulPromise<void, SynchronizationCloseError>;
  }> {
  const { capabilities, membership, mode } = parts;
  const events = new EventHub<SynchronizationEvent>(parts.onListenerError);
  /** Claims without an answer, and those of them that were already given back. */
  const asking = new Set<string>();
  const givenUp = new Set<string>();
  let closing: LimitfulPromise<void, SynchronizationCloseError> | undefined;
  let synchronizing: Promise<void> = Promise.resolve();

  // Closing does not wait for the scopes whose turn has not come.
  const isStopped = () => closing !== undefined || membership.isClosed;

  const leave = membership.join({
    synchronize: () => {
      synchronizing = parts.synchronize(isStopped);
      return synchronizing;
    },
    healthChanged: parts.healthChanged,
  });
  const stopEvents = membership.subscribe((event) => {
    if (event.type === "instances-changed") return;
    events.emit({ ...event, instances: parts.instances() });
  });

  const snapshot = (): CoordinatedSnapshot =>
    Object.freeze({
      type: "coordinated",
      mode,
      // Without the provider, each controller enforces the limit on its own.
      health: closing === undefined ? membership.health : "degraded",
      instances: parts.instances(),
    });

  const claim = async (
    name: string,
    request: SynchronizationClaim,
  ): Promise<LimitfulResult<ClaimDecision, SynchronizationError>> => {
    const key = keyOf(name, request);
    asking.add(key);
    try {
      const decision =
        closing === undefined ? await parts.claim(name, request) : undefined;
      asking.delete(key);
      if (givenUp.has(key) && decision?.type === "granted") {
        await parts.release(name, decision.claim);
      }
      return decision === undefined
        ? fail({ type: "synchronization-closed" })
        : succeed(decision);
    } catch (cause) {
      return fail({ type: "synchronization-failed", cause });
    } finally {
      asking.delete(key);
      givenUp.delete(key);
    }
  };

  const release = async (
    name: string,
    granted: GrantedClaim,
  ): Promise<LimitfulResult<void, SynchronizationError>> => {
    const key = keyOf(name, granted.request);
    if (asking.has(key)) {
      // There may be nothing to give back yet, so the answer does it.
      givenUp.add(key);
      return succeed(undefined);
    }
    try {
      await parts.release(name, granted);
      return succeed(undefined);
    } catch (cause) {
      return fail({ type: "synchronization-failed", cause });
    }
  };

  const close = async (): Promise<
    LimitfulResult<void, SynchronizationCloseError>
  > => {
    leave();
    // A lease that is extended after its claim was given back would stay.
    await synchronizing.catch(() => undefined);
    let result: LimitfulResult<void, SynchronizationCloseError> =
      succeed(undefined);
    try {
      await parts.close();
    } catch (cause) {
      result = fail({ type: "synchronization-close-failed", cause });
    }
    if (parts.isOwned) {
      const left = await membership.close();
      if (result.ok) result = left;
    }
    stopEvents();
    return result;
  };

  return Object.freeze({
    mode,
    capabilities,
    scope: (name: string): SynchronizationScope => {
      requireText("The name of a scope", name);
      return Object.freeze<SynchronizationScope>({
        name,
        mode,
        capabilities,
        claim: (request) => claim(name, request),
        release: (granted) => release(name, granted),
        forgetRule: (controllerId) => {
          if (closing === undefined) parts.forgetRule(name, controllerId);
        },
        snapshot,
        onChange: (listener) =>
          parts.onChange(name, () =>
            callSafely(listener, parts.onListenerError),
          ),
      });
    },
    snapshot: () => {
      const { health, instances } = snapshot();
      const state = closing === undefined ? "open" : "closed";
      return Object.freeze({ state, mode, health, instances } as const);
    },
    subscribe: (listener: (event: SynchronizationEvent) => void) =>
      events.subscribe(listener),
    close: () => {
      closing ??= toLimitfulPromise(close());
      return closing;
    },
  });
}

const keyOf = (scope: string, { identity }: SynchronizationClaim): string =>
  `${identity.controllerId}|${identity.reservation}|${scope}`;
