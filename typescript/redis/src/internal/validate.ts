import type { Duration } from "limitful";

/** Throws unless `value` is a finite duration above zero. */
export function requireDuration(name: string, value: unknown): Duration {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(
      `${name} must be a duration above zero, such as seconds(5). Received ${String(value)}.`,
    );
  }
  return value as Duration;
}

/** Throws unless `value` is a whole number above zero. */
export function requirePositiveInteger(name: string, value: unknown): number {
  if (!Number.isSafeInteger(value) || (value as number) < 1) {
    throw new RangeError(
      `${name} must be a whole number of at least 1. Received ${String(value)}.`,
    );
  }
  return value as number;
}

export function requireText(name: string, value: unknown): string {
  if (typeof value !== "string" || value === "") {
    throw new TypeError(`${name} must be a string that is not empty.`);
  }
  return value;
}

/** Throws unless `owner[method]` is a function. */
export function requireMethod(
  name: string,
  owner: unknown,
  method: string,
): void {
  const member = (owner as Record<string, unknown> | null | undefined)?.[
    method
  ];
  if (typeof member !== "function") {
    throw new TypeError(
      `${name}.${method} must be a function. Received ${typeof member}.`,
    );
  }
}

export function requireOptionalFunction(name: string, value: unknown): void {
  if (value !== undefined && typeof value !== "function") {
    throw new TypeError(
      `${name} must be a function. Received ${typeof value}.`,
    );
  }
}
