export const commandNames = [
  "each",
  "batch",
  "retry",
  "config",
  "status",
] as const;

export type CommandName = (typeof commandNames)[number];

const summaries: Readonly<Record<CommandName, string>> = {
  each: "Run one command per input, never more than N at once",
  batch: "Collect inputs, then run one command for the whole batch",
  retry: "Run one command again when it fails",
  config: "Print the resolved limitful.toml and where each value came from",
  status: "Show the limit shared through Redis and who is using it",
};

const width = Math.max(...commandNames.map((name) => name.length));

export const usage = (): string =>
  [
    "Usage: limitful <command> [options]",
    "",
    "Commands:",
    ...commandNames.map(
      (name) => `  ${name.padEnd(width)}  ${summaries[name]}`,
    ),
    "",
    "Options:",
    "  -h, --help     Print this help",
    "  -v, --version  Print the version",
    "",
  ].join("\n");
