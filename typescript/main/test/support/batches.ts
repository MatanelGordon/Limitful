import {
  type AsyncAccumulatorOptions,
  type BatchContext,
  createAsyncAccumulator,
  milliseconds,
  type Result,
} from "../../src/index.js";
import { type Item, item } from "./tasks.js";
import { settle, VirtualClock } from "./virtual-clock.js";

export type Rejected = Readonly<{ type: "rejected"; id: number }>;
export type ItemResult = Result<string, Rejected>;
type Options = AsyncAccumulatorOptions<Item, string, Rejected>;

export const done = ({ id }: Item): ItemResult => ({
  ok: true,
  value: `done ${id}`,
});

/** A batch function whose every call stays pending until the test ends it. */
export class ManualBatches {
  /** The item ids of every call, in call order. */
  readonly calls: number[][] = [];
  readonly contexts: BatchContext[] = [];
  running = 0;
  peak = 0;
  readonly #open = new Map<
    number,
    {
      inputs: readonly Item[];
      resolve: (results: readonly ItemResult[]) => void;
      reject: (error: unknown) => void;
    }
  >();

  readonly run = (
    inputs: readonly Item[],
    context: BatchContext,
  ): Promise<readonly ItemResult[]> => {
    const call = this.calls.push(inputs.map(({ id }) => id)) - 1;
    this.contexts.push(context);
    this.running++;
    this.peak = Math.max(this.peak, this.running);
    return new Promise<readonly ItemResult[]>((resolve, reject) => {
      this.#open.set(call, { inputs, resolve, reject });
    }).finally(() => {
      this.running--;
    });
  };

  /** The calls that have not ended, oldest first. */
  get open(): number[] {
    return [...this.#open.keys()];
  }

  /** Ends a call, by default with one success per item. */
  async finish(call: number, results?: readonly ItemResult[]): Promise<void> {
    await settle();
    const { inputs, resolve } = this.#take(call);
    resolve(results ?? inputs.map(done));
    await settle();
  }

  async fail(call: number, error: unknown): Promise<void> {
    await settle();
    this.#take(call).reject(error);
    await settle();
  }

  async finishAll(): Promise<void> {
    // A batch function is called a microtask after its batch has started.
    await settle();
    while (this.#open.size > 0) {
      for (const call of this.#open.keys()) await this.finish(call);
    }
  }

  #take(call: number) {
    const open = this.#open.get(call);
    if (open === undefined) throw new Error(`Batch ${call} is not running.`);
    this.#open.delete(call);
    return open;
  }
}

/** An accumulator with batches of three and a window of 100 ms. */
export function setupBatches(options: Partial<Options> = {}) {
  const clock = new VirtualClock(0);
  const batches = new ManualBatches();
  const accumulator = createAsyncAccumulator(batches.run, {
    maxBatchSize: 3,
    accumulationInterval: milliseconds(100),
    clock,
    ...options,
  } as Options);
  const submit = (id: number, signal?: AbortSignal) =>
    accumulator.submit(item(id), { id: `i${id}`, signal });
  return { accumulator, batches, clock, submit };
}

/** The same bound on the size of a batch, given as a size and as a constant weight of 1. */
export const BOUNDS = [
  { bound: "size", setup: setupBatches },
  {
    bound: "weight",
    setup: ({ maxBatchSize = 3, ...rest }: Partial<Options> = {}) =>
      setupBatches({
        ...rest,
        maxBatchSize: undefined,
        weight: () => 1,
        maxBatchWeight: maxBatchSize,
      }),
  },
];
