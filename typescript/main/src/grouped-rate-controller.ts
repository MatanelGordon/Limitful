import type {
  ConcurrencyCallOptions,
  Controller,
  ControllerEvent,
  ControllerSnapshot,
  OwnerOptions,
  QueueOptions,
} from "./controller.js";
import type { GroupRoutingError, LimitfulError } from "./errors.js";
import { createScheduledController } from "./internal/controller-base.js";
import type { Gate } from "./internal/gate.js";
import {
  queueWarnings,
  readOwnerOptions,
  readQueueOptions,
} from "./internal/options.js";
import { readScope } from "./internal/synchronization/read-scope.js";
import { ignoreRejection, textOf } from "./internal/user-values.js";
import {
  requireFunction,
  requireInteger,
  requireNoAdaptive,
} from "./internal/validate.js";
import type { SlotEvent } from "./rate-controller.js";
import type { SynchronizationScope } from "./synchronization/types.js";

/** The limit of one group and the rules of its own queue. */
export type GroupDefinition = QueueOptions &
  Readonly<{
    /** The most tasks of this group that may run at the same time. */
    concurrency: number;
  }>;

export type GroupDefinitions = Readonly<Record<string, GroupDefinition>>;

/** What happens to a call for which `groupBy` returns an unknown name. */
export type UnmatchedGroup<Group extends string> =
  Readonly<{ type: "reject" }> | Readonly<{ type: "use-group"; group: Group }>;

export type GroupedRateControllerOptions<
  Input extends object,
  Groups extends GroupDefinitions,
> = OwnerOptions &
  Readonly<{
    groups: Groups;
    /** Names the group of a call. It runs once per call and must be fast and free of side effects. */
    groupBy: (input: Readonly<Input>) => keyof Groups & string;
    /** Defaults to rejecting the call. */
    unmatched?: UnmatchedGroup<keyof Groups & string> | undefined;
    /** The most tasks that may run at the same time across all groups. */
    globalConcurrency?: number | undefined;
    /** Shares the limits with other processes. Omit it for in-process limits. */
    synchronization?: SynchronizationScope | undefined;
  }>;

export type GroupSnapshot = Readonly<{
  concurrency: number;
  inFlight: number;
  queued: number;
  waitingForQueue: number;
}>;

export type GroupedRateSnapshot<Group extends string = string> =
  ControllerSnapshot &
    Readonly<{
      globalConcurrency: number | undefined;
      groups: Readonly<Record<Group, GroupSnapshot>>;
    }>;

export type GroupedRateEvent = ControllerEvent | SlotEvent;

/** A hypothetical call to one group. */
export type GroupAdmission<Group extends string> = Omit<
  ConcurrencyCallOptions,
  "id" | "signal"
> &
  Readonly<{ group: Group }>;

/** Limits how many tasks run at the same time, for each of a fixed set of groups. */
export interface GroupedRateController<
  Input extends object,
  Group extends string = string,
> extends Controller<
  GroupedRateSnapshot<Group>,
  GroupedRateEvent,
  ConcurrencyCallOptions,
  Input,
  LimitfulError | GroupRoutingError,
  [call: GroupAdmission<Group>]
> {
  readonly kind: "grouped-rate-controller";
}

/**
 * Creates a controller with a separate limit and queue for each group.
 *
 * With `globalConcurrency`, all groups also share one limit. The call with the
 * highest priority then goes first, and among equals the one that has waited
 * longest. A group that is full does not hold up the others.
 */
export function createGroupedRateController<
  Input extends object,
  const Groups extends GroupDefinitions,
>(
  options: GroupedRateControllerOptions<Input, Groups>,
): GroupedRateController<Input, keyof Groups & string> {
  type Group = keyof Groups & string;
  const { groupBy, groups, unmatched = { type: "reject" } } = options;
  requireFunction("groupBy", groupBy);
  const scope = readScope(
    { name: "GroupedRateController", limit: "grouped" },
    options.synchronization,
  );
  requireNoAdaptive("", options);
  const globalConcurrency =
    options.globalConcurrency === undefined
      ? undefined
      : requireInteger("globalConcurrency", options.globalConcurrency);

  const names = readNames(groups);
  const limits = names.map((name) =>
    requireInteger(`groups.${name}.concurrency`, groups[name]?.concurrency),
  );
  const lanes = names.map((name) => ({
    ...readQueueOptions(groups[name] as GroupDefinition, `groups.${name}.`),
    group: name,
  }));
  for (const name of names) {
    requireNoAdaptive(`groups.${name}.`, groups[name] as GroupDefinition);
  }
  const laneByName = new Map(names.map((name, lane) => [name, lane]));
  const fallback = readFallback(unmatched, laneByName);

  const { controller, scheduler } = createScheduledController<
    GroupedRateEvent,
    ConcurrencyCallOptions,
    LimitfulError | GroupRoutingError,
    [call: GroupAdmission<Group>]
  >({
    idPrefix: "grouped-rate",
    owner: readOwnerOptions(options),
    warnings: lanes.flatMap((lane, index) => [
      ...queueWarnings(lane, `groups.${lane.group}.`),
      ...unreachableLimit(lane.group, limits[index] ?? 0, globalConcurrency),
    ]),
    lanes,
    limit: {
      gate: createGroupGate(limits, globalConcurrency),
      claims: scope && {
        scope,
        heldWhileRunning: true,
        describe: (identity, _job, lane) => ({
          type: "grouped-concurrency",
          identity,
          group: names[lane] as string,
          limit: limits[lane] as number,
          ...(globalConcurrency === undefined
            ? {}
            : { globalLimit: globalConcurrency }),
        }),
      },
      ...(globalConcurrency === undefined ? {} : { lanesShareLimit: true }),
      announces: "slots",
    },
    router: {
      route: (input, jobId) => {
        let group: unknown;
        try {
          group = ignoreRejection(groupBy(input as Readonly<Input>));
        } catch (cause) {
          return { type: "group-resolution-failed", jobId, cause };
        }
        return (
          laneByName.get(group as string) ??
          fallback ?? { type: "unmatched-group", jobId, group: textOf(group) }
        );
      },
      laneOf: (call) => laneByName.get((call as GroupAdmission<Group>).group),
    },
  });

  return Object.freeze({
    ...controller,
    kind: "grouped-rate-controller",
    snapshot: () =>
      Object.freeze({
        ...scheduler.snapshot(),
        globalConcurrency,
        groups: Object.freeze(
          Object.fromEntries(
            scheduler.lanes.map((lane, index) => [
              names[index],
              Object.freeze({
                concurrency: limits[index],
                inFlight: lane.inFlight,
                queued: lane.queued,
                waitingForQueue: lane.waiting.length,
              }),
            ]),
          ),
        ) as GroupedRateSnapshot<Group>["groups"],
      }),
  });
}

function readNames(groups: GroupDefinitions): readonly string[] {
  const names =
    typeof groups === "object" && groups !== null ? Object.keys(groups) : [];
  if (names.length === 0) {
    throw new TypeError("groups must define at least one group.");
  }
  return names;
}

/** The lane of unmatched calls, or undefined if they are rejected. */
function readFallback(
  unmatched: UnmatchedGroup<string>,
  laneByName: ReadonlyMap<string, number>,
): number | undefined {
  if (unmatched.type === "reject") return undefined;
  if (unmatched.type !== "use-group") {
    throw new TypeError(
      `unmatched.type must be "reject" or "use-group". Received ${String((unmatched as { type: unknown }).type)}.`,
    );
  }
  const lane = laneByName.get(unmatched.group);
  if (lane === undefined) {
    throw new TypeError(
      `unmatched.group must be one of the groups. Received ${unmatched.group}.`,
    );
  }
  return lane;
}

const unreachableLimit = (
  group: string,
  concurrency: number,
  globalConcurrency = Infinity,
) =>
  concurrency > globalConcurrency
    ? [
        {
          code: "group-limit-above-global",
          message: `groups.${group}.concurrency is ${concurrency}, but globalConcurrency allows only ${globalConcurrency} running tasks in total.`,
        },
      ]
    : [];

/** A start needs a slot of its group and, if there is a global limit, one of that too. */
function createGroupGate(
  limits: readonly number[],
  globalConcurrency = Infinity,
): Gate {
  const inFlight = limits.map(() => 0);
  let total = 0;
  const add = (lane: number, change: 1 | -1): void => {
    inFlight[lane] = (inFlight[lane] ?? 0) + change;
    total += change;
  };
  return {
    eligibleAt: (lane) =>
      total < globalConcurrency && (inFlight[lane] ?? 0) < (limits[lane] ?? 0)
        ? -Infinity
        : Infinity,
    reserve: (lane) => add(lane, 1),
    confirm: () => {},
    rollback: (lane) => add(lane, -1),
    release: (lane) => add(lane, -1),
  };
}
