/**
 * A caller's signal that counts its listeners. Not `vi.spyOn`, which keeps every
 * signal, and all that listens to it, until the run ends.
 */
export function listenedSignal() {
  const abort = new AbortController();
  const { signal } = abort;
  let held = 0;
  const add = signal.addEventListener.bind(signal);
  const remove = signal.removeEventListener.bind(signal);
  signal.addEventListener = ((...args: Parameters<typeof add>) => {
    held++;
    add(...args);
  }) as typeof add;
  signal.removeEventListener = ((...args: Parameters<typeof remove>) => {
    held--;
    remove(...args);
  }) as typeof remove;
  return {
    abort,
    signal,
    /** Listeners added and not removed. */
    held: () => held,
  };
}
