/**
 * For what a function of the user returns, if nothing else reads it. A type check
 * lets an async function pass for a `void` one, and a promise that rejects with
 * nobody watching would end a Node process.
 */
export function ignoreRejection(returned: unknown): void {
  if (returned instanceof Promise) returned.catch(() => undefined);
}

/** `String(value)`, for a value of the user that may refuse to become one. */
export function textOf(value: unknown): string {
  try {
    return String(value);
  } catch {
    return "a value that cannot be shown";
  }
}
