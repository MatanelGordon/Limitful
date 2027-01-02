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

// Strings first, so that a `//` inside one does not begin a comment.
const STRING_OR_COMMENT =
  /("(?:\\.|[^"\\\n])*"|'(?:\\.|[^'\\\n])*'|`(?:\\.|[^`\\])*`)|\/\*[\s\S]*?\*\/|\/\/.*$/gm;

const withoutComments = (code: string): string =>
  code.replaceAll(
    STRING_OR_COMMENT,
    (_, text: string | undefined) => text ?? "",
  );

const RUNTIME_NAMES =
  /\b(?:process|navigator|Deno|Bun)\b|\btypeof\s+(?:window|document|require|module)\b/;
const RUNTIME_STRINGS =
  /^(?:process|navigator|window|document|Deno|Bun|userAgent|node:.*|SIG[A-Z]+)$/;

/** Whether code uses such a name. The text of an error may contain one. */
function mentionsRuntime(code: string): boolean {
  const strings: string[] = [];
  const names = code.replaceAll(
    STRING_OR_COMMENT,
    (_, text: string | undefined) => {
      if (text === undefined) return "";
      strings.push(text.slice(1, -1));
      const inserted = text.startsWith("`")
        ? text.matchAll(/\$\{([^}]*)\}/g)
        : [];
      return `"" ${Array.from(inserted, ([, it]) => it).join(" ")}`;
    },
  );
  return (
    RUNTIME_NAMES.test(names) || strings.some((it) => RUNTIME_STRINGS.test(it))
  );
}

/** What the code imports, exports from or loads, as it is written there. */
const importsOf = (code: string): string[] =>
  [
    ...withoutComments(code).matchAll(
      /\b(?:from|import)\s*\(?\s*(["'`])(.+?)\1/g,
    ),
  ].map(([, , specifier = ""]) => specifier);

// LC-013: core installs no signal handler and does not check where it runs
describe("independence of the runtime", () => {
  it("never mentions a runtime in its code", () => {
    expect(Object.keys(sources).length).toBeGreaterThan(30);
    const found = Object.entries(sources)
      .filter(([, code]) => mentionsRuntime(code))
      .map(([path]) => path);
    expect(found).toEqual([]);
  });

  it("imports only its own files", () => {
    const imported = Object.entries(sources).flatMap(([path, code]) =>
      importsOf(code).map((specifier) => ({ path, specifier })),
    );
    expect(imported.length).toBeGreaterThan(100);
    expect(
      imported.filter(({ specifier }) => !/^\.\.?\//.test(specifier)),
    ).toEqual([]);
  });

  // The two tests above prove nothing if their patterns miss what they look for.
  it.each([
    `if (typeof process !== "undefined") {}`,
    `if (typeof window === "object") {}`,
    `if (typeof document === "object") {}`,
    `if (typeof require === "function") {}`,
    `const { process: host } = globalThis as Host;`,
    `const host = (globalThis as Host).process;`,
    `const host = globalThis["process"];`,
    `process.on("exit", stop);`,
    `if (navigator?.product === "ReactNative") {}`,
    `const url = "https://example.com"; process.exit();`,
    `if ("Deno" in globalThis) {}`,
    "const text = `Node ${process.version}`;",
    `listen("SIGTERM");`,
  ])("would find a runtime in %s", (code) => {
    expect(mentionsRuntime(code)).toBe(true);
  });

  it.each([
    `// In Node, process.exit() ends it.`,
    `/** Lives in this process. */`,
    `throw new Error("Every process would adapt the limit on its own.");`,
    `const mode = "in-process";`,
    "throw new Error(`${path}: every process has its own.`);",
    `if (typeof host.setImmediate === "function") {}`,
    `const processed = 1;`,
  ])("finds no runtime in %s", (code) => {
    expect(mentionsRuntime(code)).toBe(false);
  });

  it.each([
    [`import { setTimeout } from "timers/promises";`, "timers/promises"],
    [`import { closeOnSignals } from "@limitful/node";`, "@limitful/node"],
    [`import "@limitful/node";`, "@limitful/node"],
    [`import {\n  a,\n} from './a.js';`, "./a.js"],
    [`export * from "node:events";`, "node:events"],
    [`const os = await import("os");`, "os"],
    [`type Emitter = import("events").EventEmitter;`, "events"],
  ])("reads the import in %s", (code, specifier) => {
    expect(importsOf(code)).toEqual([specifier]);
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
