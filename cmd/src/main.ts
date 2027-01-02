import { commandNames, usage } from "./help.js";
import type { Io } from "./io.js";
import { readVersion } from "./version.js";

export type Env = Readonly<Record<string, string | undefined>>;

const USAGE_ERROR = 2;

const isCommand = (word: string): boolean =>
  (commandNames as readonly string[]).includes(word);

/**
 * Runs the tool and returns its exit code. Everything it prints goes through
 * `io`, so callers decide where that is.
 */
export const main = (
  argv: readonly string[],
  io: Io,
  _env: Env,
): Promise<number> => Promise.resolve(run(argv, io));

const run = (argv: readonly string[], io: Io): number => {
  const [first] = argv;

  if (first === undefined) {
    io.stderr.write(usage());
    return USAGE_ERROR;
  }
  if (argv.includes("--help") || argv.includes("-h")) {
    io.stdout.write(usage());
    return 0;
  }
  if (first === "--version" || first === "-v") {
    io.stdout.write(`${readVersion()}\n`);
    return 0;
  }
  if (isCommand(first)) {
    io.stderr.write(`limitful: "${first}" is not implemented yet.\n`);
    return USAGE_ERROR;
  }
  io.stderr.write(
    `limitful: unknown command "${first}". Run "limitful --help" for the list.\n`,
  );
  return USAGE_ERROR;
};
