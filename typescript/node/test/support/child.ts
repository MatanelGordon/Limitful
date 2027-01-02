import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import process from "node:process";
import { text } from "node:stream/consumers";
import { fileURLToPath } from "node:url";

export const packageFolder = fileURLToPath(new URL("../..", import.meta.url));

/** Compiles this package for the child processes, which cannot load its source. */
export function buildForChildren(): void {
  const tsc = new URL(
    "../../../node_modules/typescript/bin/tsc",
    import.meta.url,
  );
  execFileSync(
    process.execPath,
    [fileURLToPath(tsc), "--project", "tsconfig.json", "--outDir", "build"],
    { cwd: packageFolder, stdio: "inherit" },
  );
}

// `raise` sends a real signal where the system has them. Windows would end the
// process at once, so there the listeners are called as Ctrl+C would call them.
const PRELUDE = `
import { createRateController, milliseconds, seconds } from "limitful";
import { closeOnSignals } from "./build/index.js";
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
    { cwd: packageFolder, stdio: ["ignore", "pipe", "pipe"] },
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
