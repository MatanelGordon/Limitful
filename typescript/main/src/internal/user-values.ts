/**
 * Watches what a function of the user returned, and hands it back. An async
 * function can pass where a plain one is expected, and a promise that rejects
 * with nobody watching would end a Node process.
 */
export function ignoreRejection<Value>(returned: Value): Value {
  if (returned instanceof Promise) returned.catch(() => undefined);
  return returned;
}

/** `String(value)`, for a value of the user that may refuse to become one. */
export function textOf(value: unknown): string {
  try {
    return String(value);
  } catch {
    return "a value that cannot be shown";
  }
}
