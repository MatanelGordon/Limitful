// `--help` text, generated from the same flag table the parser uses.

import { flagsForCommand, FLAGS, type FlagSpec } from './flags.js';
import { COMMANDS, type CommandName } from './types.js';

const SUMMARY: Readonly<Record<CommandName, string>> = {
  each: 'Run one command per input, never more than N at once',
  batch: 'Collect inputs, then run one command for the whole batch',
  retry: 'Run one command again when it fails',
  config: 'Print the resolved configuration and where each value came from',
  status: 'Show each sync, its shared limit and who is using it',
};

const USAGE: Readonly<Record<CommandName, string>> = {
  each: 'limitful each [flags] [-- command...] [::: inputs...]',
  batch: 'limitful batch [flags] [-- command...]',
  retry: 'limitful retry [flags] -- command...',
  config: 'limitful config [--profile <name>]',
  status: 'limitful status [--profile <name>]',
};

const EXAMPLES: Readonly<Record<CommandName, readonly string[]>> = {
  each: [
    'limitful each -j 4 -- npm test {} ::: pkg-a pkg-b pkg-c',
    'git ls-files "*.png" | limitful each -j 8 -- oxipng {}',
    'limitful each --from urls.txt --rate 10/s -- curl -fsS {}',
  ],
  batch: [
    'limitful batch --watch "src/**/*.ts" -- tsc -p .',
    'cat ids.txt | limitful batch --max 50 --window 2s -- ./import {files}',
  ],
  retry: [
    'limitful retry -- npm ci',
    'limitful retry --attempts 5 --delay 2s --backoff exponential -- curl -fsS https://example.com/health',
  ],
  config: ['limitful config --profile ci'],
  status: ['limitful status --profile ci'],
};

function label(flag: FlagSpec): string {
  const names = flag.names.join(', ');
  return flag.placeholder === undefined ? names : `${names} ${flag.placeholder}`;
}

function flagLines(flags: readonly FlagSpec[], command: CommandName | undefined): string[] {
  const width = Math.max(...flags.map((flag) => label(flag).length));
  return flags.map((flag) => {
    const shown =
      command === undefined ? undefined : (flag.defaults?.[command] ?? flag.defaultText);
    const suffix =
      flag.id === 'help' || flag.id === 'version' || shown === undefined
        ? ''
        : ` (default: ${shown})`;
    return `  ${label(flag).padEnd(width)}  ${flag.help}${suffix}`;
  });
}

function commandHelp(command: CommandName): string {
  return [
    `Usage: ${USAGE[command]}`,
    '',
    `${SUMMARY[command]}.`,
    '',
    'Flags:',
    ...flagLines(flagsForCommand(command), command),
    '',
    'Examples:',
    ...EXAMPLES[command].map((line) => `  ${line}`),
    '',
  ].join('\n');
}

function topHelp(): string {
  const global = FLAGS.filter((flag) => flag.commands.length === COMMANDS.length);
  const width = Math.max(...COMMANDS.map((command) => command.length));
  return [
    'limitful: run many commands under a hard concurrency limit, or collapse bursts of changes into one run',
    '',
    'Usage: limitful [flags] <command> [flags] [-- command...] [::: inputs...]',
    '',
    'Commands:',
    ...COMMANDS.map((command) => `  ${command.padEnd(width)}  ${SUMMARY[command]}`),
    '',
    'Flags:',
    ...flagLines(global, undefined),
    '',
    'Run `limitful <command> --help` for the flags of a command.',
    '',
  ].join('\n');
}

/** The help text of one command, or the top-level help when `command` is undefined. */
export function renderHelp(command: CommandName | undefined): string {
  return command === undefined ? topHelp() : commandHelp(command);
}
