import { vi } from "vitest";

/** A signal that counts the work it is given. Its cost grows with its listeners. */
export function countedSignal() {
  const abort = new AbortController();
  const { signal } = abort;
  let removedAfterAbort = 0;
  const add = vi.spyOn(signal, "addEventListener");
  const remove = vi.spyOn(signal, "removeEventListener");
  remove.mockImplementation((...args) => {
    if (signal.aborted) removedAfterAbort++;
    AbortSignal.prototype.removeEventListener.apply(signal, args);
  });
  return {
    abort,
    signal,
    added: () => add.mock.calls.length,
    removed: () => remove.mock.calls.length,
    removedAfterAbort: () => removedAfterAbort,
  };
}
