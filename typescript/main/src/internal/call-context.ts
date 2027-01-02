/**
 * Runtimes such as Node.js let code keep a value along a chain of asynchronous
 * steps (`AsyncLocalStorage`), for example the id of the request it works for.
 * A queued task is started by whatever frees its slot, which belongs to the
 * chain of somebody else. These helpers bring it back to its own caller.
 *
 * They need nothing from the runtime: a callback given to `then` runs in the
 * context in which `then` was called.
 */
type Work = () => void;
type Enter = (work: Work) => void;

/** Keeps what a broken clock throws out of promises. It is an uncaught exception, as in a timer. */
export const perform = (work: Work): void => {
  try {
    work();
  } catch (error) {
    queueMicrotask(() => {
      throw error;
    });
  }
};

/** Returns a function that runs work once, in a later microtask, in the context of this moment. */
function captureContext(): Enter {
  let enter!: Enter;
  const entered = new Promise<Work>((resolve) => {
    enter = resolve;
  });
  void entered.then(perform);
  return enter;
}

/** The context of one call. */
export class CallContext {
  #later: Enter | undefined;
  #hasStarted = false;

  /** Starts the task of the call. Use it once. While the caller's code still runs, it starts at once. */
  readonly enter: Enter = (work) => {
    this.#hasStarted = true;
    if (this.#later === undefined) work();
    else this.#later(work);
  };

  /** Call before returning to the caller. Remembers the context if the task has not started. */
  leave(): void {
    if (!this.#hasStarted) this.#later = captureContext();
  }
}

/** The context in which something long-lived was created, for work that belongs to none of its callers. */
export class HomeContext {
  #next = captureContext();
  #pending: Work[] = [];

  /** Runs work in a later microtask. */
  run(work: Work): void {
    this.#pending.push(work);
    if (this.#pending.length > 1) return;
    this.#next(() => {
      // This runs at home, so here the way back can be kept for the next time.
      this.#next = captureContext();
      const pending = this.#pending;
      this.#pending = [];
      for (const it of pending) perform(it);
    });
  }
}
