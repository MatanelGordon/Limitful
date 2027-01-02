import type { Duration } from "../duration.js";

/** Throws unless `value` is a whole number of at least `minimum`. */
export function requireInteger(
  name: string,
  value: unknown,
  minimum = 1,
): number {
  if (!Number.isSafeInteger(value) || (value as number) < minimum) {
    throw new RangeError(
      `${name} must be a whole number of at least ${minimum}. Received ${String(value)}.`,
    );
  }
  return value as number;
}

/** Throws unless `value` is a finite duration above zero. */
export function requireDuration(name: string, value: unknown): Duration {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(
      `${name} must be a duration above zero, such as seconds(5). Received ${String(value)}.`,
    );
  }
  return value as Duration;
}

export function optionalDuration(
  name: string,
  value: unknown,
): Duration | undefined {
  return value === undefined ? undefined : requireDuration(name, value);
}

/** Throws unless `value` is a function. */
export function requireFunction(name: string, value: unknown): void {
  if (typeof value !== "function") {
    throw new TypeError(
      `${name} must be a function. Received ${typeof value}.`,
    );
  }
}

/** Throws unless `owner[method]` is a function. */
export function requireMethod<Owner extends object>(
  name: string,
  owner: Owner,
  method: keyof Owner & string,
): void {
  requireFunction(`${name}.${method}`, owner[method]);
}

/** Refuses a policy where no limit could follow it. */
export function requireNoAdaptive(path: string, options: object): void {
  if ((options as { adaptive?: unknown }).adaptive !== undefined) {
    throw new TypeError(
      `${path}adaptive is not supported by grouped controllers.`,
    );
  }
}

/**
 * Refuses anything that is no policy, also null and false. Processes that share
 * a limit would each raise it on their own, so that is refused as well.
 */
export function refuseSharedAdaptive(
  options: Readonly<{ adaptive?: unknown; synchronization?: unknown }>,
): void {
  if (options.adaptive === undefined) return;
  requireFunction("adaptive", options.adaptive);
  if (options.synchronization !== undefined) {
    throw new TypeError(
      "adaptive cannot be combined with synchronization: every process would adapt the shared limit on its own.",
    );
  }
}
