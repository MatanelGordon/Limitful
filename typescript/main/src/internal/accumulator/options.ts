import type {
  AsyncAccumulatorOptions,
  BatchController,
  CompensationContext,
  Correlation,
  OverMaxPolicy,
} from "../../async-accumulator.js";
import type { Awaitable, ConfigurationWarning } from "../../controller.js";
import type { Duration } from "../../duration.js";
import type { LaneOptions } from "../lane.js";
import {
  type Owner,
  queueWarnings,
  readOwnerOptions,
  readQueueOptions,
} from "../options.js";
import {
  optionalDuration,
  requireDuration,
  requireFunction,
  requireInteger,
  requireMethod,
} from "../validate.js";

export type AccumulatorSettings = Readonly<{
  queue: Omit<LaneOptions, "group">;
  maxBatchSize: number;
  maxBatchWeight: number;
  /** Undefined if every item weighs 1. */
  weight: ((input: object) => number) | undefined;
  overMax: OverMaxPolicy["type"];
  accumulationInterval: Duration;
  maxConcurrentBatches: number;
  itemExecutionTimeout: Duration | undefined;
  batchExecutionTimeout: Duration | undefined;
  correlation: Correlation<object, unknown, object>;
  compensate:
    | ((
        context: CompensationContext<object, unknown, object>,
      ) => Awaitable<void>)
    | undefined;
  controller: BatchController | undefined;
}>;

export function readAccumulatorOptions<
  Input extends object,
  Value,
  Failure extends object,
>(
  given: AsyncAccumulatorOptions<Input, Value, Failure>,
): {
  settings: AccumulatorSettings;
  owner: Owner;
  warnings: readonly ConfigurationWarning[];
} {
  // Callers without type checks may leave them out.
  if (typeof given !== "object" || (given as unknown) === null) {
    throw new TypeError(
      "The options must be an object with accumulationInterval and a batch bound, such as maxBatchSize.",
    );
  }
  if ("executionTimeout" in given && given.executionTimeout !== undefined) {
    throw new TypeError(
      "executionTimeout does not apply to an accumulator. Use itemExecutionTimeout or batchExecutionTimeout.",
    );
  }
  // The caller's types already match each other. Inside, they are only passed on.
  const options = given as unknown as AsyncAccumulatorOptions<
    object,
    unknown,
    object
  >;
  const { compensate, controller } = options;
  if (compensate !== undefined) requireFunction("compensate", compensate);
  if (controller !== undefined) requireMethod("controller", controller, "wrap");
  const queue = readQueueOptions(options);
  const bounds = readBounds(options);
  const accumulationInterval = requireDuration(
    "accumulationInterval",
    options.accumulationInterval,
  );
  return {
    settings: {
      queue,
      ...bounds,
      accumulationInterval,
      maxConcurrentBatches: requireInteger(
        "maxConcurrentBatches",
        options.maxConcurrentBatches ?? 1,
      ),
      itemExecutionTimeout: optionalDuration(
        "itemExecutionTimeout",
        options.itemExecutionTimeout,
      ),
      batchExecutionTimeout: optionalDuration(
        "batchExecutionTimeout",
        options.batchExecutionTimeout,
      ),
      correlation: readCorrelation(options.correlation),
      compensate,
      controller,
    },
    owner: readOwnerOptions(options),
    warnings: [
      ...queueWarnings(queue),
      ...batchWarnings(queue, bounds.maxBatchSize, accumulationInterval),
    ],
  };
}

/** Warnings about batches that can never fill, or items that can never join one. */
function batchWarnings(
  { maxQueued, queueWaitTimeout }: AccumulatorSettings["queue"],
  maxBatchSize: number,
  accumulationInterval: Duration,
): ConfigurationWarning[] {
  const warnings: ConfigurationWarning[] = [];
  if (Number.isFinite(maxBatchSize) && maxQueued < maxBatchSize) {
    warnings.push({
      code: "queue-below-batch-size",
      message: `maxQueued (${maxQueued}) is below maxBatchSize (${maxBatchSize}), so the queue is full before a batch is.`,
    });
  }
  if (
    queueWaitTimeout !== undefined &&
    queueWaitTimeout <= accumulationInterval
  ) {
    warnings.push({
      code: "queue-wait-within-interval",
      message: `queueWaitTimeout (${queueWaitTimeout} ms) is not above accumulationInterval (${accumulationInterval} ms), so an item can time out before its batch starts.`,
    });
  }
  return warnings;
}

function readBounds(
  options: AsyncAccumulatorOptions<object, unknown, object>,
): Pick<
  AccumulatorSettings,
  "maxBatchSize" | "maxBatchWeight" | "weight" | "overMax"
> {
  const { maxBatchSize, maxBatchWeight, overMax, weight } = options;
  if (weight === undefined) {
    if (maxBatchWeight !== undefined || overMax !== undefined) {
      throw new TypeError("maxBatchWeight and overMax need a weight function.");
    }
    return {
      maxBatchSize: requireInteger("maxBatchSize", maxBatchSize),
      maxBatchWeight: Infinity,
      weight,
      overMax: "reject",
    };
  }
  requireFunction("weight", weight);
  // A plain string has no type, and must not pass for the default.
  const policy =
    overMax === undefined ? "reject" : (overMax as OverMaxPolicy | null)?.type;
  if (policy !== "reject" && policy !== "run-alone") {
    throw new TypeError(
      `overMax.type must be "reject" or "run-alone", as in { type: "run-alone" }. Received ${String(policy)}.`,
    );
  }
  return {
    maxBatchSize:
      maxBatchSize === undefined
        ? Infinity
        : requireInteger("maxBatchSize", maxBatchSize),
    maxBatchWeight: requireInteger("maxBatchWeight", maxBatchWeight),
    weight,
    overMax: policy,
  };
}

function readCorrelation(
  correlation: Correlation<object, unknown, object> = { type: "positional" },
): Correlation<object, unknown, object> {
  switch (correlation.type) {
    case "positional": {
      const { mismatch = "fail-batch" } = correlation;
      if (mismatch !== "fail-batch" && mismatch !== "fail-missing") {
        throw new TypeError(
          `correlation.mismatch must be "fail-batch" or "fail-missing". Received ${String(mismatch)}.`,
        );
      }
      return { type: "positional", mismatch };
    }
    case "keyed": {
      const { errorKey, inputKey, outputKey } = correlation;
      requireFunction("correlation.inputKey", inputKey);
      requireFunction("correlation.outputKey", outputKey);
      if (errorKey !== undefined) {
        requireFunction("correlation.errorKey", errorKey);
      }
      return { type: "keyed", inputKey, outputKey, errorKey };
    }
    default:
      throw new TypeError(
        `correlation.type must be "positional" or "keyed". Received ${String((correlation as { type: unknown }).type)}.`,
      );
  }
}
