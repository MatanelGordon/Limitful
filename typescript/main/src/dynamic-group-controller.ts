import type {
  AdaptiveCapacityPolicy,
  AdaptiveEvent,
} from "./adaptive-capacity.js";
import type {
  CallOptions,
  Controller,
  ControllerEvent,
  ControllerSnapshot,
  OwnerOptions,
  QueueOptions,
} from "./controller.js";
import type { Duration } from "./duration.js";
import type {
  GroupCapacityError,
  GroupRoutingError,
  LimitfulError,
} from "./errors.js";
import { DynamicGroups } from "./internal/dynamic/dynamic-groups.js";
import { readPolicySource } from "./internal/dynamic/group-policy.js";
import { createIdSource } from "./internal/identity.js";
import { announceWarnings, readOwnerOptions } from "./internal/options.js";
import {
  requireDuration,
  requireFunction,
  requireInteger,
} from "./internal/validate.js";
import { type Host, wrapResultTask, wrapTask } from "./internal/wrap.js";
import type { SlotEvent } from "./rate-controller.js";
import type {
  SynchronizationScope,
  SynchronizationSnapshot,
} from "./synchronization/types.js";
import type { ThroughputOnlyEvent } from "./throughput-controller.js";
import type { Quota, ThroughputRule } from "./throughput-rule.js";

/** The settings every group has, whatever its limit. */
export type DynamicGroupQueueOptions = Omit<QueueOptions, "maxQueued"> &
  Pick<OwnerOptions, "clock" | "gracefulShutdownPeriod"> &
  Readonly<{
    /**
     * The most calls of this group that may wait in its queue. There is no
     * default, because the total is this number times `maxActiveGroups`.
     */
    maxQueued: number;
    /**
     * Shares the limit of this group with other processes. Use a scope of its
     * own for each group, or their limits are one. `globalConcurrency` is never
     * shared: it counts the tasks of this controller, and a call takes one of
     * its slots while the scope decides. A slow scope can hold up other groups.
     */
    synchronization?: SynchronizationScope | undefined;
    /**
     * Moves the limit of this group with the load, never above `limit`. Not
     * together with `synchronization`. A group is kept while its policy holds
     * the limit below normal, until the cooldown after an overclock ends, and
     * until the policy has seen every throttled or overloaded call.
     * A policy that never returns to normal without work keeps its groups.
     */
    adaptive?: AdaptiveCapacityPolicy | undefined;
  }>;

/** A group that limits how many tasks run at the same time. */
export type DynamicRateGroup = DynamicGroupQueueOptions &
  Readonly<{
    /** The most tasks of this group that may run at the same time. */
    limit: number;
    per?: null | undefined;
    strategy?: never;
    minimumStartSpacing?: never;
    smooth?: never;
    quota?: never;
  }>;

/** A group that limits how much work starts over time: `limit` credits per `per`. */
export type DynamicThroughputGroup = DynamicGroupQueueOptions &
  Omit<ThroughputRule, "quota"> &
  Readonly<{
    /** Not `manual`: a group has no `adjustQuota()`, so its credits could never come back. */
    quota?: Exclude<Quota, Readonly<{ type: "manual" }>> | undefined;
  }>;

/** The limit and queue of one group. `per` decides what `limit` counts. */
export type DynamicGroupConfiguration =
  DynamicRateGroup | DynamicThroughputGroup;

/**
 * Where the settings of a group come from: a function, or a table of all groups
 * that may exist. The function runs once each time a group is created. It must
 * be fast, synchronous and free of side effects.
 */
export type GroupConfigurationSource<Key extends string> =
  | ((key: Key) => DynamicGroupConfiguration)
  | readonly Readonly<{ key: Key; config: DynamicGroupConfiguration }>[];

/** What happens to a call whose group is not in the table. */
export type UnknownGroup = Readonly<{ type: "reject" }>;

export type DynamicGroupControllerOptions<
  Input extends object,
  Key extends string = string,
> = OwnerOptions &
  Readonly<{
    /** Names the group of a call. It runs once per call and must be fast and free of side effects. */
    groupBy: (input: Readonly<Input>) => Key;
    configureGroup: GroupConfigurationSource<Key>;
    /** Only for a table of groups. Defaults to rejecting the call. */
    unknownGroup?: UnknownGroup | undefined;
    /**
     * How long a group is kept after its last work ended. A throughput group
     * stays longer, until its budget is as good as new: with `per` or a quota of
     * a day, one call can keep its group for a day.
     */
    idleTimeToLive: Duration;
    /**
     * The most groups that may exist at once. Calls for more are refused, and no
     * group in use is removed. Idle groups that `idleTimeToLive` keeps count too.
     */
    maxActiveGroups: number;
    /**
     * The most tasks that may run at the same time across all groups.
     * Recommended: group limits add up. With `synchronization`, a call that waits
     * for the answer of its scope counts too.
     */
    globalConcurrency?: number | undefined;
  }>;

/** How many tasks the current groups could run at the same time. */
export type MaxConcurrency =
  /** `globalConcurrency` holds, whatever the groups allow. */
  | Readonly<{ type: "global-limit"; limit: number }>
  /** The sum of the limits of the groups that exist now. */
  | Readonly<{ type: "computed"; limit: number }>
  /** A throughput group exists, and it does not limit running tasks. */
  | Readonly<{ type: "unbounded" }>;

/** Totals over all groups. Its size does not depend on the number of groups. */
export type DynamicGroupSnapshot = ControllerSnapshot &
  Readonly<{
    activeGroups: number;
    maxActiveGroups: number;
    /** The most groups that ever existed at once. */
    peakActiveGroups: number;
    rateGroups: number;
    throughputGroups: number;
    /** Groups removed since creation because they were idle. */
    evictedGroups: number;
    /** Calls refused as `group-capacity-reached`. */
    refusedCalls: number;
    globalConcurrency: number | undefined;
    maxConcurrency: MaxConcurrency;
    /**
     * What holds for every group that exists now and has a scope: the weakest
     * mode, `degraded` if any of them is, and `instances` if they all agree.
     * `none` if no group has a scope. Events name the group that changed.
     */
    synchronization: SynchronizationSnapshot;
  }>;

type GroupEnvelope = Readonly<{
  controllerId: string;
  occurredAt: number;
  group: string;
}>;

/** Events about groups. Keys are often chosen by clients: do not use them as metric labels. */
export type GroupLifecycleEvent =
  | (GroupEnvelope &
      Readonly<{ type: "group-created"; policy: "rate" | "throughput" }>)
  | (GroupEnvelope &
      Readonly<{
        /** Ends the health of its scope too: no `synchronization-recovered` follows. */
        type: "group-evicted";
        policy: "rate" | "throughput";
        idleForMs: number;
      }>)
  | (GroupEnvelope &
      Readonly<{
        /** A call needed a new group while `maxActiveGroups` were in use. */
        type: "group-capacity-reached";
        jobId: string;
        maxActiveGroups: number;
      }>);

/**
 * Events of a {@link DynamicGroupController}. All that concern a group name it,
 * and their `queueDepth` and `inFlight` count that group alone.
 */
export type DynamicGroupEvent =
  | ((
      | ControllerEvent
      | SlotEvent
      | AdaptiveEvent
      | Extract<
          ThroughputOnlyEvent,
          Readonly<{ type: "credits-spent" | "eligibility-delayed" }>
        >
    ) &
      Readonly<{ group?: string }>)
  | GroupLifecycleEvent;

/** A hypothetical call to one group. */
export type DynamicGroupAdmission<Key extends string> = Omit<
  CallOptions,
  "id" | "signal"
> &
  Readonly<{ group: Key }>;

/** Gives every key its own limit and queue, created when the key is first used. */
export interface DynamicGroupController<
  Input extends object,
  Key extends string = string,
> extends Controller<
  DynamicGroupSnapshot,
  DynamicGroupEvent,
  CallOptions,
  Input,
  LimitfulError | GroupRoutingError | GroupCapacityError,
  [call: DynamicGroupAdmission<Key>]
> {
  readonly kind: "dynamic-group-controller";
}

/**
 * Creates a controller with a separate limit for each key that `groupBy`
 * returns, such as a tenant, an API key or an address.
 *
 * A group is created by its first call and removed once it has been idle for
 * `idleTimeToLive`. A group with queued or running work is never removed.
 *
 * With `globalConcurrency`, all groups also share one limit. The call with the
 * highest priority then goes first, and among equals the one that has waited
 * longest. A group that is full does not hold up the others.
 *
 * `canStartNow` and `estimateStart` create no group. For one that does not exist
 * yet, they assume that its first call may start, and make room as a call would
 * by removing a group that has been idle for long enough.
 */
export function createDynamicGroupController<
  Input extends object,
  Key extends string = string,
>(
  options: DynamicGroupControllerOptions<Input, Key>,
): DynamicGroupController<Input, Key> {
  const { groupBy } = options;
  requireFunction("groupBy", groupBy);
  const globalConcurrency =
    options.globalConcurrency === undefined
      ? undefined
      : requireInteger("globalConcurrency", options.globalConcurrency);
  const owner = readOwnerOptions(options);
  const idleTimeToLive = requireDuration(
    "idleTimeToLive",
    options.idleTimeToLive,
  );
  const source = readPolicySource(options, {
    globalConcurrency,
    idleTimeToLive,
  });
  const groups = new DynamicGroups({
    owner,
    source,
    idleTimeToLive,
    maxActiveGroups: requireInteger("maxActiveGroups", options.maxActiveGroups),
    globalConcurrency,
  });
  const host: Host = {
    createJobId: createIdSource("job"),
    accepting: () => groups.accepting,
    onClosing: (listener) => groups.onClosing(listener),
    route: (input, jobId) => {
      try {
        return groups.route(groupBy(input as Readonly<Input>), jobId);
      } catch (cause) {
        return groups.unresolved(jobId, cause);
      }
    },
    report: (call, error) => groups.report(call, error),
  };
  return Object.freeze({
    id: groups.id,
    kind: "dynamic-group-controller",
    warnings: announceWarnings(source.warnings, owner),
    wrap: (task, wrapOptions) => wrapTask(host, task, wrapOptions),
    wrapResult: (task, wrapOptions) => wrapResultTask(host, task, wrapOptions),
    canStartNow: (call) => groups.canStartNow(call),
    estimateStart: (call) => groups.estimateStart(call),
    snapshot: () => groups.snapshot(),
    subscribe: (listener) => groups.events.subscribe(listener),
    close: (closeOptions) => groups.close(closeOptions),
  } satisfies DynamicGroupController<Input, Key>);
}
