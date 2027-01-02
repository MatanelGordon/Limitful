import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import process from "node:process";
import { text } from "node:stream/consumers";
import { fileURLToPath } from "node:url";

const fromHere = (path: string): string =>
  fileURLToPath(new URL(path, import.meta.url));

/** Where the scripts run. */
export const buildFolder = fromHere("../../build");

/**
 * Compiles this package and the source of `limitful` for the child processes,
 * which cannot load TypeScript. So nothing has to be built before the tests.
 */
export function buildForChildren(): void {
  rmSync(buildFolder, { recursive: true, force: true });
  execFileSync(
    process.execPath,
    [
      fromHere("../../../node_modules/typescript/bin/tsc"),
      "--project",
      fromHere("../../tsconfig.children.json"),
    ],
    { stdio: "inherit" },
  );
  // A package of its own, or the name `@limitful/node` would mean the folder above.
  writeFiles(".", { "package.json": '{ "type": "module" }' });
  writeFiles("node_modules/@limitful/node", {
    "package.json": '{ "type": "module", "exports": "./index.js" }',
    "index.js": 'export * from "../../../node/src/index.js";',
  });
  writeFiles("node_modules/limitful", {
    "package.json": '{ "type": "module", "exports": "./index.js" }',
    "index.js": 'export * from "../../main/src/index.js";',
  });
}

function writeFiles(folder: string, files: Record<string, string>): void {
  const target = join(buildFolder, folder);
  mkdirSync(target, { recursive: true });
  for (const [name, content] of Object.entries(files)) {
    writeFileSync(join(target, name), content);
  }
}

// `raise` sends a real signal where the system has them. Windows would end the
// process at once, so there the listeners are called as Ctrl+C would call them.
const PRELUDE = `
import { createRateController, milliseconds, seconds } from "limitful";
import { closeOnSignals } from "@limitful/node";
const onError = (error) => console.log("error", error.type);
const raise = (signal) => process.platform === "win32"
  ? process.emit(signal, signal) : process.kill(process.pid, signal);
const controller = createRateController({ concurrency: 1 });
`;

/** Runs a script in a process of its own. It may send its own signals. */
export function runChild(script: string) {
  const child = spawn(
    process.execPath,
    ["--input-type=module", "--eval", PRELUDE + script],
    { cwd: buildFolder, stdio: ["ignore", "pipe", "pipe"] },
  );
  const output = Promise.all([text(child.stdout), text(child.stderr)]);
  return {
    child,
    /** Resolves when the script has written its first line. */
    ready: once(child.stdout, "data"),
    ended: async () => {
      const [status, signal] = (await once(child, "close")) as [
        number | null,
        NodeJS.Signals | null,
      ];
      const [stdout, stderr] = await output;
      return {
        status,
        signal,
        lines: stdout.split("\n").filter(Boolean),
        stderr,
      };
    },
  };
}
