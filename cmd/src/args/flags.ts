// The flag table. One list drives the parser, `--help`, and the docs test that compares it with
// the flag tables in cmd/README.md. The wording of `help` and `defaultText` follows the README.

import { COMMANDS, type CommandName, type ParsedFlags } from './types.js';

export { COMMANDS };

/** How a flag's value is read and checked (see `values.ts`). */
export type ValueKind =
  | 'int'
  | 'duration'
  | 'duration-or-off'
  | 'rate'
  | 'text'
  | 'path'
  | 'shell'
  | 'backoff'
  | 'exit-codes'
  | 'param'
  | 'delimiter'
  | 'separator'
  | 'glob'
  | 'id';

export type FlagId = keyof ParsedFlags | 'param' | 'profile' | 'help' | 'version';

export interface FlagSpec {
  readonly id: FlagId;
  /** Aliases as typed, in README order: short ones first, the long name last. */
  readonly names: readonly string[];
  /** `<n>`: what the value looks like in help. Absent for a flag that takes no value. */
  readonly placeholder?: string;
  /** Absent for a flag that takes no value. */
  readonly kind?: ValueKind;
  /** May be given more than once; the values are combined. */
  readonly repeatable?: boolean;
  readonly commands: readonly CommandName[];
  /** The default as the README's table writes it. */
  readonly defaultText: string;
  /** A different default for one command (`retry` attempts to 3). */
  readonly defaults?: Readonly<Partial<Record<CommandName, string>>>;
  readonly help: string;
}

const ALL: readonly CommandName[] = COMMANDS;
const RUNNERS: readonly CommandName[] = ['each', 'batch', 'retry'];
const EACH: readonly CommandName[] = ['each'];
const BATCH: readonly CommandName[] = ['batch'];

export const FLAGS: readonly FlagSpec[] = [
  {
    id: 'concurrency',
    names: ['-j', '-P', '--concurrency'],
    placeholder: '<n>',
    kind: 'int',
    commands: EACH,
    defaultText: '4',
    help: 'Hard ceiling on commands running at once ([rate-controller] concurrency)',
  },
  {
    id: 'rate',
    names: ['--rate'],
    placeholder: '<n>/<s|m>',
    kind: 'rate',
    commands: EACH,
    defaultText: 'off',
    help: 'Also cap how many start per second or minute',
  },
  {
    id: 'retryId',
    names: ['--retry-id'],
    placeholder: '<id>',
    kind: 'id',
    commands: RUNNERS,
    defaultText: 'none',
    help: 'Attach the [[retry]] entry with this id',
  },
  {
    id: 'syncId',
    names: ['--sync-id'],
    placeholder: '<id>',
    kind: 'id',
    commands: ['each', 'batch'],
    defaultText: 'none',
    help: 'Attach the [[sync]] entry with this id',
  },
  {
    id: 'attempts',
    names: ['--attempts'],
    placeholder: '<n>',
    kind: 'int',
    commands: RUNNERS,
    defaultText: '1',
    defaults: { retry: '3' },
    help: 'Total runs per command, first run included (retry quick-override, see [[retry]])',
  },
  {
    id: 'delayMs',
    names: ['--delay'],
    placeholder: '<dur>',
    kind: 'duration',
    commands: RUNNERS,
    defaultText: 'none',
    help: 'Wait before the next attempt (retry quick-override)',
  },
  {
    id: 'backoff',
    names: ['--backoff'],
    placeholder: '<fixed|exponential>',
    kind: 'backoff',
    commands: RUNNERS,
    defaultText: 'fixed',
    help: 'fixed waits --delay every time; exponential doubles it each attempt, with jitter, and needs --delay',
  },
  {
    id: 'maxDelayMs',
    names: ['--max-delay'],
    placeholder: '<dur>',
    kind: 'duration',
    commands: RUNNERS,
    defaultText: 'none',
    help: 'Upper bound for exponential backoff',
  },
  {
    id: 'retryOn',
    names: ['--retry-on'],
    placeholder: '<codes>',
    kind: 'exit-codes',
    repeatable: true,
    commands: RUNNERS,
    defaultText: 'any non-zero',
    help: 'Exit codes worth retrying, comma-separated or repeated (1,75); any other failure is final',
  },
  {
    id: 'timeoutMs',
    names: ['--timeout'],
    placeholder: '<dur>',
    kind: 'duration',
    commands: RUNNERS,
    defaultText: 'off',
    help: 'Kill a command that runs longer (30s, 2m)',
  },
  {
    id: 'keepGoing',
    names: ['--keep-going'],
    commands: EACH,
    defaultText: 'off',
    help: 'Do not stop launching after the first failure (keep-going)',
  },
  {
    id: 'from',
    names: ['-a', '--from'],
    placeholder: '<file>',
    kind: 'path',
    commands: EACH,
    defaultText: 'stdin',
    help: 'Read inputs from a file',
  },
  {
    id: 'null',
    names: ['-0', '--null'],
    commands: EACH,
    defaultText: 'off',
    help: 'Inputs are separated by a NUL byte (for find -print0)',
  },
  {
    id: 'delimiter',
    names: ['-d', '--delimiter'],
    placeholder: '<text>',
    kind: 'delimiter',
    commands: EACH,
    defaultText: 'newline',
    help: 'Inputs are separated by this text (\\n, \\t, \\0 and , work)',
  },
  {
    id: 'words',
    names: ['--words'],
    commands: EACH,
    defaultText: 'off',
    help: "Split inputs like xargs's default mode: on whitespace, with quotes and backslashes",
  },
  {
    id: 'sep',
    names: ['--sep'],
    placeholder: '<text|words>',
    kind: 'separator',
    commands: EACH,
    defaultText: 'none',
    help: 'Split each input into fields, for {1}, {2}, ... words uses xargs quoting rules',
  },
  {
    id: 'param',
    names: ['-p', '--param'],
    placeholder: '<name>=<value>',
    kind: 'param',
    repeatable: true,
    commands: EACH,
    defaultText: 'none',
    help: 'Set a parameter for this run (repeatable)',
  },
  {
    id: 'dryRun',
    names: ['--dry-run'],
    commands: EACH,
    defaultText: 'off',
    help: 'Print the commands that would run, and run nothing',
  },
  {
    id: 'stream',
    names: ['--stream'],
    commands: EACH,
    defaultText: 'off',
    help: 'Print output live with an [input] prefix instead of buffered',
  },
  {
    id: 'shell',
    names: ['--shell'],
    placeholder: '<name>',
    kind: 'shell',
    commands: RUNNERS,
    defaultText: 'none',
    help: 'Run the command through a shell: bash, sh, pwsh, powershell, cmd or auto',
  },
  {
    id: 'watch',
    names: ['--watch'],
    placeholder: '<glob>',
    kind: 'glob',
    repeatable: true,
    commands: BATCH,
    defaultText: 'off',
    help: 'Inputs are changed files matching the glob (repeatable). Without it, inputs are stdin lines',
  },
  {
    id: 'window',
    names: ['--window'],
    placeholder: '<dur|off>',
    kind: 'duration-or-off',
    commands: BATCH,
    defaultText: '200ms',
    help: 'Quiet time after the last input; when it passes, the batch runs. off means only --max and end of input start a batch',
  },
  {
    id: 'max',
    names: ['--max'],
    placeholder: '<n>',
    kind: 'int',
    commands: BATCH,
    defaultText: '1000',
    help: 'Run as soon as this many distinct inputs are waiting',
  },
  {
    id: 'profile',
    names: ['--profile'],
    placeholder: '<name>',
    kind: 'text',
    commands: ALL,
    defaultText: 'none',
    help: 'Select a [profiles.<name>] table (also LIMITFUL_PROFILE)',
  },
  {
    id: 'help',
    names: ['-h', '--help'],
    commands: ALL,
    defaultText: '',
    help: 'Show this help',
  },
  {
    id: 'version',
    names: ['--version'],
    commands: ALL,
    defaultText: '',
    help: 'Print the version',
  },
];

export function flagsForCommand(command: CommandName): readonly FlagSpec[] {
  return FLAGS.filter((flag) => flag.commands.includes(command));
}

/** The long name used in messages (`--concurrency` for `-j`). */
export function canonicalName(flag: FlagSpec): string {
  return flag.names.find((name) => name.startsWith('--')) ?? flag.names[0] ?? '';
}

export function findFlag(name: string, flags: readonly FlagSpec[] = FLAGS): FlagSpec | undefined {
  return flags.find((flag) => flag.names.includes(name));
}
