import type { Clock } from "../../clock.js";
import type { ConfigurationWarning } from "../../controller.js";
import type { Duration } from "../../duration.js";
import type {
  DynamicGroupConfiguration,
  DynamicGroupControllerOptions,
} from "../../dynamic-group-controller.js";
import type { ThroughputRule } from "../../throughput-rule.js";
import { type Connection, readConnection, ruleToCheck } from "../connection.js";
import type { LaneOptions } from "../lane.js";
import { queueWarnings, readQueueOptions } from "../options.js";
import { readThroughputRule } from "../throughput/read-rule.js";
import {
  optionalDuration,
  requireFunction,
  requireInteger,
  requireMethod,
} from "../validate.js";
import { ignoreRejection } from "../user-values.js";

/** The checked configuration of one group. Any number of children can be made from it. */
export type GroupPolicy = Readonly<{
  limit:
    | Readonly<{ type: "rate"; concurrency: number }>
    | Readonly<{ type: "throughput"; rule: ThroughputRule }>;
  connection: Connection;
  lane: Omit<LaneOptions, "group">;
  /** Undefined uses the owner's. */
  clock: Clock | undefined;
  gracefulShutdownPeriod: Duration | undefined;
  warnings: readonly ConfigurationWarning[];
}>;

export type PolicySource = Readonly<{
  /** Problems that are known before any group exists. */
  warnings: readonly ConfigurationWarning[];
  /** False for a key that no group may have. */
  has: (key: string) => boolean;
  /** Runs user code, which may throw. So does an invalid configuration. */
  policyOf: (key: string) => GroupPolicy;
}>;

/** Settings of the controller that the policy of a group is compared with. */
type Surroundings = Readonly<{
  globalConcurrency: number | undefined;
  idleTimeToLive: Duration;
}>;

/** Reads `configureGroup`. A table is checked and copied at once, a function is kept. */
export function readPolicySource<Input extends object, Key extends string>(
  {
    configureGroup,
    unknownGroup,
  }: Pick<
    DynamicGroupControllerOptions<Input, Key>,
    "configureGroup" | "unknownGroup"
  >,
  surroundings: Surroundings,
): PolicySource {
  if (!Array.isArray(configureGroup)) {
    requireFunction("configureGroup, if it is not a table,", configureGroup);
    if (unknownGroup !== undefined) {
      throw new TypeError(
        "unknownGroup needs a table of groups. A configureGroup function decides about every key itself.",
      );
    }
    const resolve = configureGroup as (key: string) => unknown;
    return {
      warnings: [],
      has: () => true,
      policyOf: (key) =>
        readGroupPolicy(ignoreRejection(resolve(key)), "", surroundings),
    };
  }
  if (unknownGroup !== undefined && unknownGroup.type !== "reject") {
    throw new TypeError(
      `unknownGroup.type must be "reject". Received ${String((unknownGroup as { type: unknown }).type)}.`,
    );
  }
  if (configureGroup.length === 0) {
    throw new TypeError("configureGroup must list at least one group.");
  }
  const table = new Map<string, GroupPolicy>();
  for (const [index, row] of configureGroup.entries()) {
    const path = `configureGroup[${index}].`;
    const key: unknown = row?.key;
    if (typeof key !== "string") {
      throw new TypeError(
        `${path}key must be a string. Received ${typeof key}.`,
      );
    }
    if (table.has(key)) {
      throw new TypeError(`configureGroup lists "${key}" more than once.`);
    }
    table.set(key, readGroupPolicy(row.config, `${path}config.`, surroundings));
  }
  return {
    warnings: Array.from(table.values(), (it) => it.warnings).flat(),
    has: (key) => table.has(key),
    policyOf: (key) => table.get(key) as GroupPolicy,
  };
}

/** Options that exist elsewhere in the library but would have no effect here. */
const MISPLACED = [
  ["onListenerError", "belongs to the dynamic group controller itself"],
  ["onWarning", "belongs to the dynamic group controller itself"],
] as const;

const THROUGHPUT_ONLY = [
  "strategy",
  "minimumStartSpacing",
  "smooth",
  "quota",
] as const;

function readGroupPolicy(
  given: unknown,
  path: string,
  { globalConcurrency = Infinity, idleTimeToLive }: Surroundings,
): GroupPolicy {
  if (typeof given !== "object" || given === null) {
    throw new TypeError(
      `${path === "" ? "configureGroup must return" : `${path.slice(0, -1)} must be`} the limit and queue of a group. Received ${String(given)}.`,
    );
  }
  const config = given as DynamicGroupConfiguration;
  const has = (option: string): boolean =>
    (config as Readonly<Record<string, unknown>>)[option] !== undefined;
  for (const [option, reason] of MISPLACED) {
    if (has(option)) throw new TypeError(`${path}${option} ${reason}.`);
  }
  if (config.maxQueued === undefined) {
    throw new TypeError(
      `${path}maxQueued is required. Every group has its own queue, so up to maxActiveGroups times this many calls may wait.`,
    );
  }
  const { clock } = config;
  if (clock !== undefined) {
    requireMethod(`${path}clock`, clock, "now");
    requireMethod(`${path}clock`, clock, "setTimer");
  }
  const lane = readQueueOptions(config, path);
  const limit = readLimit(config, path, has);
  const connection = readConnection(
    config,
    limit.type === "rate"
      ? { ceiling: limit.concurrency }
      : ruleToCheck(limit.rule),
    { name: "DynamicGroupController", limit: limit.type, path },
  );
  return {
    limit,
    connection,
    lane,
    clock,
    gracefulShutdownPeriod: optionalDuration(
      `${path}gracefulShutdownPeriod`,
      config.gracefulShutdownPeriod,
    ),
    warnings: [
      ...queueWarnings(lane, path),
      ...(connection.policy?.warnings ?? []),
      ...(limit.type === "rate" && limit.concurrency > globalConcurrency
        ? [
            {
              code: "group-limit-above-global",
              message: `${path}limit is ${limit.concurrency}, but globalConcurrency allows only ${globalConcurrency} running tasks in total.`,
            },
          ]
        : []),
      ...(limit.type === "throughput"
        ? outlivingWarnings(limit.rule, idleTimeToLive, path)
        : []),
    ],
  };
}

/** Warnings about starts that count for longer than an idle group is meant to live. */
function outlivingWarnings(
  { per, quota }: ThroughputRule,
  idleTimeToLive: Duration,
  path: string,
): readonly ConfigurationWarning[] {
  const periods = [
    ["per", per],
    ["quota.every", quota?.type === "manual" ? 0 : (quota?.every ?? 0)],
  ] as const;
  return periods
    .filter(([, period]) => period > idleTimeToLive)
    .map(([option, period]) => ({
      code: "group-outlives-idle-time",
      message: `${path}${option} is ${period} ms, which is longer than idleTimeToLive, ${idleTimeToLive} ms. An idle group is kept until its past starts no longer count, and takes one of the maxActiveGroups until then.`,
    }));
}

function readLimit(
  config: DynamicGroupConfiguration,
  path: string,
  has: (option: string) => boolean,
): GroupPolicy["limit"] {
  if (config.per === undefined || config.per === null) {
    for (const option of THROUGHPUT_ONLY) {
      if (has(option)) {
        throw new TypeError(
          `${path}${option} needs ${path}per. Without it, the limit counts running tasks.`,
        );
      }
    }
    return {
      type: "rate",
      concurrency: requireInteger(`${path}limit`, config.limit),
    };
  }
  const rule = readThroughputRule(config as ThroughputRule, path);
  if (rule.quota?.type === "manual") {
    throw new TypeError(
      `${path}quota.type cannot be "manual": a group has no adjustQuota(), so spent credits would never come back.`,
    );
  }
  return { type: "throughput", rule };
}
