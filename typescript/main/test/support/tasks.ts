import type { TaskContext } from "../../src/index.js";

export type Item = Readonly<{ id: number }>;

/** A task whose every call stays pending until the test ends it. */
export class ManualTask<Value = string> {
  readonly started: number[] = [];
  readonly contexts = new Map<number, TaskContext>();
  running = 0;
  peak = 0;
  readonly #calls = new Map<
    number,
    { resolve: (value: Value) => void; reject: (error: unknown) => void }
  >();

  readonly run = (item: Item, context: TaskContext): Promise<Value> => {
    this.started.push(item.id);
    this.contexts.set(item.id, context);
    this.running++;
    this.peak = Math.max(this.peak, this.running);
    return new Promise<Value>((resolve, reject) => {
      this.#calls.set(item.id, { resolve, reject });
    }).finally(() => {
      this.running--;
    });
  };

  succeed(id: number, value = `done ${id}` as Value): void {
    this.#take(id).resolve(value);
  }

  fail(id: number, error: unknown): void {
    this.#take(id).reject(error);
  }

  /** Ends every call that is running now. */
  succeedAll(): void {
    for (const id of [...this.#calls.keys()]) this.succeed(id);
  }

  #take(id: number) {
    const call = this.#calls.get(id);
    if (call === undefined) throw new Error(`Call ${id} is not running.`);
    this.#calls.delete(id);
    return call;
  }
}

export const item = (id: number): Item => ({ id });

/** Events collected from a controller, and the `type` of each. */
export function recordEvents<Event extends Readonly<{ type: string }>>(
  source: Readonly<{
    subscribe(listener: (event: Event) => void): () => void;
  }>,
): { events: Event[]; types: () => string[] } {
  const events: Event[] = [];
  source.subscribe((event) => events.push(event));
  return { events, types: () => events.map((event) => event.type) };
}
