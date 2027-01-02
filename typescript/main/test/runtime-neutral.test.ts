import { describe, expect, it } from "vitest";
import {
  createAsyncAccumulator,
  createProbe,
  createRateController,
  milliseconds,
  seconds,
} from "../src/index.js";

type Emitter = Readonly<{ eventNames(): unknown[] }>;
const host = (globalThis as unknown as { process: Emitter }).process;

declare global {
  interface ImportMeta {
    /** Vite replaces the call with the files, so it has to be written just so. */
    glob(pattern: string, options: object): Record<string, string>;
  }
}

const sources = import.meta.glob("../src/**/*.ts", {
  query: "?raw",
  import: "default",
  eager: true,
});

const withoutComments = (code: string): string =>
  code.replaceAll(/\/\*[\s\S]*?\*\/|(?<!:)\/\/.*$/gm, "");

// LC-013: core installs no signal handler and does not check where it runs
describe("independence of the runtime", () => {
  it("never mentions a runtime in its code", () => {
    expect(Object.keys(sources).length).toBeGreaterThan(30);
    const runtimes =
      /\bprocess\s*[.?[]|["'`]process["'`]|["'`]node:|\bDeno\b|\bBun\b|userAgent|["'`]SIG[A-Z]+["'`]/;
    const found = Object.entries(sources)
      .filter(([, code]) => runtimes.test(withoutComments(code)))
      .map(([path]) => path);
    expect(found).toEqual([]);
  });

  it("adds no listener to the process while it works", async () => {
    const before = host.eventNames();
    const controller = createRateController({ concurrency: 1 });
    const probe = createProbe(async () => 1, { every: seconds(1) });
    const accumulator = createAsyncAccumulator(
      async (items: readonly object[]) =>
        items.map(() => ({ ok: true, value: 1 }) as const),
      { maxBatchSize: 1, accumulationInterval: milliseconds(1), controller },
    );
    await accumulator.submit({}).orThrow();
    expect(host.eventNames()).toEqual(before);
    await Promise.all([accumulator.close(), probe.close()]);
    await controller.close().orThrow();
    expect(host.eventNames()).toEqual(before);
  });
});
