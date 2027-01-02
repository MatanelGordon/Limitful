import type { Correlation } from "../../async-accumulator.js";
import { isLimitfulResult, type Result } from "../../result.js";
import { ignoreRejection } from "../user-values.js";

type ItemResult = Result<unknown, object>;

/** One result per input. `undefined` marks an input without one, where that is allowed. */
export type Correlated =
  | Readonly<{ type: "matched"; results: readonly (ItemResult | undefined)[] }>
  | Readonly<{ type: "failed"; cause: unknown }>
  | Readonly<{ type: "violated"; reason: string }>;

const violated = (reason: string): Correlated => ({ type: "violated", reason });

/** Matches what a batch function returned with the inputs it was given. */
export function correlate(
  inputs: readonly object[],
  returned: unknown,
  correlation: Correlation<object, unknown, object>,
): Correlated {
  if (isLimitfulResult(returned)) {
    return returned.ok
      ? correlate(inputs, returned.value, correlation)
      : { type: "failed", cause: returned.error };
  }
  if (!Array.isArray(returned)) {
    return violated("The batch function must return an array of results.");
  }
  const wrong = returned.findIndex((it) => !isResult(it));
  if (wrong >= 0) {
    // An async `map` without `Promise.all` returns promises, which may reject.
    returned.forEach(ignoreRejection);
    return violated(
      `Result ${wrong} must be { ok: true, value } or { ok: false, error }.`,
    );
  }
  const results = returned as readonly ItemResult[];
  if (correlation.type === "keyed") {
    return matchKeys(inputs, results, correlation);
  }
  const lenient = correlation.mismatch === "fail-missing";
  return results.length === inputs.length ||
    (lenient && results.length < inputs.length)
    ? { type: "matched", results: inputs.map((_, index) => results[index]) }
    : violated(
        `The batch function returned ${results.length} results for ${inputs.length} items.`,
      );
}

function matchKeys(
  inputs: readonly object[],
  results: readonly ItemResult[],
  {
    errorKey,
    inputKey,
    outputKey,
  }: Extract<Correlation<object, unknown, object>, { type: "keyed" }>,
): Correlated {
  const byKey = new Map<string, ItemResult[]>();
  for (const result of results) {
    if (!result.ok && errorKey === undefined) {
      return violated(
        "The batch function returned a failed item, and correlation.errorKey is not set to tell which.",
      );
    }
    const key = ignoreRejection(
      result.ok
        ? outputKey(result.value)
        : (errorKey as (error: object) => string)(result.error),
    );
    const same = byKey.get(key);
    if (same === undefined) byKey.set(key, [result]);
    else same.push(result);
  }
  const indexesByKey = new Map<string, number[]>();
  inputs.forEach((input, index) => {
    const key = ignoreRejection(inputKey(input));
    const same = indexesByKey.get(key);
    if (same === undefined) indexesByKey.set(key, [index]);
    else same.push(index);
  });

  const matched: (ItemResult | undefined)[] = inputs.map(() => undefined);
  for (const [key, indexes] of indexesByKey) {
    const found = byKey.get(key);
    if (found === undefined) return violated(`No result has the key "${key}".`);
    // Equal inputs share one result, or get one each.
    if (found.length !== 1 && found.length !== indexes.length) {
      return violated(`${found.length} results have the key "${key}".`);
    }
    indexes.forEach((index, turn) => {
      matched[index] = found[turn] ?? found[0];
    });
    byKey.delete(key);
  }
  const [unknown] = byKey.keys();
  return unknown === undefined
    ? { type: "matched", results: matched }
    : violated(`No item has the returned key "${unknown}".`);
}

const isResult = (value: unknown): value is ItemResult =>
  typeof value === "object" &&
  value !== null &&
  "ok" in value &&
  (value.ok === true
    ? "value" in value
    : value.ok === false && "error" in value);
