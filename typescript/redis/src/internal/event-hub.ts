/** Delivers events synchronously and keeps a throwing listener away from the emitter. */
export class EventHub<Event extends object> {
  readonly #listeners = new Set<
    Readonly<{ listener: (event: Event) => void }>
  >();
  readonly #onListenerError: ((error: unknown) => void) | undefined;

  constructor(onListenerError?: (error: unknown) => void) {
    this.#onListenerError = onListenerError;
  }

  subscribe(listener: (event: Event) => void): () => void {
    const entry = { listener };
    this.#listeners.add(entry);
    return () => {
      this.#listeners.delete(entry);
    };
  }

  emit(event: Event): void {
    Object.freeze(event);
    for (const { listener } of Array.from(this.#listeners)) {
      callSafely(() => listener(event), this.#onListenerError);
    }
  }
}

/** Runs code of the application, and reports what it throws now or later. */
export function callSafely(
  // `void` in the type of a listener also admits async functions.
  call: () => unknown,
  onError: ((error: unknown) => void) | undefined,
): void {
  const report = (error: unknown): void => {
    try {
      // A type check lets an async hook pass for a `void` one.
      const returned: unknown = onError?.(error);
      if (returned instanceof Promise) returned.catch(() => undefined);
    } catch {
      // The hook is the last place a telemetry failure can go.
    }
  };
  try {
    const returned = call();
    if (returned instanceof Promise) returned.catch(report);
  } catch (error) {
    report(error);
  }
}
