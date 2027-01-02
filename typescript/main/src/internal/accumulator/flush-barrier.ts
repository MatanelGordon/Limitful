import { deferResult, type LimitfulResult, succeed } from "../../result.js";

/** The items submitted between two flushes. */
export type Epoch = {
  /** Items whose callers still wait. */
  unsettled: number;
  /** A flush waits for it, and no item joins any more. */
  sealed: boolean;
  readonly done: ReturnType<typeof deferResult<void, never>>;
};

const createEpoch = (): Epoch => ({
  unsettled: 0,
  sealed: false,
  done: deferResult<void, never>(),
});

/** Tells a flush when everything submitted before it has its outcome. */
export class FlushBarrier {
  /** Oldest first. Only the last one is not sealed. */
  readonly #epochs: Epoch[] = [];
  #current = createEpoch();

  /** Counts an item that a later flush has to wait for. */
  join(): Epoch {
    this.#current.unsettled++;
    return this.#current;
  }

  leave(epoch: Epoch): void {
    epoch.unsettled--;
    // An epoch is only done when the ones before it are.
    for (;;) {
      const oldest = this.#epochs[0];
      if (oldest === undefined || oldest.unsettled > 0) return;
      this.#epochs.shift();
      oldest.done.settle(succeed(undefined));
    }
  }

  /** Flushes without an item between them share one epoch. */
  seal(): Promise<LimitfulResult<void, never>> {
    if (this.#current.unsettled > 0) {
      this.#current.sealed = true;
      this.#epochs.push(this.#current);
      this.#current = createEpoch();
    }
    return (
      this.#epochs.at(-1)?.done.promise ?? Promise.resolve(succeed(undefined))
    );
  }
}
