import { getEventListeners } from "node:events";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import {
  seconds,
  type StartDeadline,
  startWithin,
  type TaskContext,
} from "../../src/index.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

/** The abort listeners that a signal has now. */
export const listenersOf = (signal: AbortSignal): number =>
  getEventListeners(signal, "abort").length;

/** A macrotask of its own. A `WeakRef` keeps its target until the job ends. */
const later = (ms: number) =>
  new Promise<void>((resolve) => setTimeout(resolve, ms));

/*
 * A value that nothing refers to any more is not always freed by the next
 * collection. On Node 22 and two cores, whole closed controllers needed up to 11
 * collections and 350 ms, and with V8's optimizing compilers off three were
 * enough. So a check collects until it sees what it expects. What something
 * really refers to is still there when the time is up.
 */
const LONGEST_WAIT = 5_000;
const PAUSE = 20;

/** What is still reachable, by name. */
export type Alive = Readonly<Record<string, number>>;

const isNothing = (alive: Alive) => Object.keys(alive).length === 0;

/** Remembers objects without keeping them alive. */
export class Watched {
  readonly #refs: Readonly<{ name: string; ref: WeakRef<object> }>[] = [];

  add<Value extends object>(name: string, value: Value): Value {
    this.#refs.push({ name, ref: new WeakRef(value) });
    return value;
  }

  get count(): number {
    return this.#refs.length;
  }

  /**
   * How many of each name are still reachable. It collects until `isExpected`
   * says so, or for `longestWait` milliseconds.
   */
  async survivors(
    isExpected: (alive: Alive) => boolean = isNothing,
    longestWait = LONGEST_WAIT,
  ): Promise<Alive> {
    const until = Date.now() + longestWait;
    for (let round = 1; ; round++) {
      await later(round <= 3 ? 0 : PAUSE);
      gc();
      if (round < 3) continue;
      const alive = this.#alive();
      if (isExpected(alive) || Date.now() >= until) return alive;
    }
  }

  #alive(): Alive {
    const alive: Record<string, number> = {};
    for (const { name, ref } of this.#refs) {
      if (ref.deref() !== undefined) alive[name] = (alive[name] ?? 0) + 1;
    }
    return alive;
  }
}

/** Watches every instance that a method of a class is called on. Returns the undo. */
export function watchInstances(
  type: Readonly<{ prototype: object }>,
  method: string,
  watched: Watched,
): () => void {
  const prototype = type.prototype as Record<string, unknown>;
  const original = prototype[method] as (...args: unknown[]) => unknown;
  const seen = new WeakSet();
  prototype[method] = function (this: object, ...args: unknown[]) {
    if (!seen.has(this)) {
      seen.add(this);
      watched.add("instance", this);
    }
    return original.apply(this, args);
  };
  return () => {
    prototype[method] = original;
  };
}

/** The items of a list, over and over. */
export const cycle = <Item>(list: readonly Item[], index: number): Item =>
  list.at(index % list.length) as Item;

/** What a call of the load does. */
export type Kind = "ok" | "throws" | "hangs";

export type Job = Readonly<{
  id: number;
  kind: Kind;
  /** Decides the group, where there are groups. */
  tenant: string;
  /** Large enough that a leak of it shows in any measure. */
  payload: number[];
}>;

const aborted = (signal: AbortSignal) =>
  new Promise<void>((resolve) => {
    if (signal.aborted) resolve();
    else signal.addEventListener("abort", () => resolve(), { once: true });
  });

/** A task that ends by itself, fails, or runs until its signal aborts. */
export const taskOf =
  (watched: Watched) => async (input: Job, context: TaskContext) => {
    if (input.kind === "throws") throw new Error(`task ${input.id}`);
    if (input.kind === "hangs") await aborted(context.signal);
    return watched.add("value", { id: input.id });
  };

export type Run = (
  input: Job,
  options?: Readonly<{
    signal?: AbortSignal | undefined;
    startDeadline?: StartDeadline | undefined;
  }>,
) => PromiseLike<unknown>;

/** Counts what was called and what has ended, without keeping either. */
export class Calls {
  made = 0;
  ended = 0;
  #next = 0;
  readonly #watched: Watched;
  readonly #aborts: AbortController[] = [];

  constructor(watched: Watched) {
    this.#watched = watched;
  }

  follow(outcome: PromiseLike<unknown>): void {
    this.made++;
    void outcome.then(() => this.ended++);
  }

  /**
   * Makes `count` calls: with the shared signal, with a signal of their own,
   * with a start deadline, failing and hanging ones.
   */
  load(run: Run, shared: AbortSignal, count: number, tenants = 3): void {
    for (let i = 0; i < count; i++) {
      const id = this.#next++;
      const kind: Kind =
        id % 7 === 3 ? "throws" : id % 11 === 5 ? "hangs" : "ok";
      const input = this.#watched.add<Job>("input", {
        id,
        kind,
        tenant: `t${id % tenants}`,
        payload: Array.from({ length: 64 }, () => id),
      });
      // A hanging call always has a way out: its own signal.
      if (kind === "hangs" || id % 5 === 1) {
        const own = new AbortController();
        this.#watched.add("signal", own.signal);
        this.#aborts.push(own);
        this.follow(run(input, { signal: own.signal }));
      } else if (id % 5 === 2) {
        this.follow(run(input, { startDeadline: startWithin(seconds(1)) }));
      } else {
        this.follow(run(input, { signal: shared }));
      }
    }
  }

  /** Aborts the signals that calls got of their own. */
  abortOwn(): void {
    for (const own of this.#aborts.splice(0)) own.abort();
  }
}
