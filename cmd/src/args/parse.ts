// The command-line parser: `limitful [global flags] <command> [flags] [-- command...] [::: inputs...]`.
//
// Hand-written so the error messages can say what to do. `--` ends the flags, and every token up to
// the first `:::` is a command token, even one that starts with a dash; everything after `:::` is
// an input. The result is a plain value, or a usage error (exit 2, 125 for `retry`).

import { nearestMatch } from '../config/suggest.js';
import { canonicalName, FLAGS, findFlag, flagsForCommand, type FlagSpec } from './flags.js';
import { buildOverrides, buildRetryFlags } from './overrides.js';
import {
  COMMANDS,
  type CommandName,
  type ParsedArgs,
  type ParsedFlags,
  type ParseOutcome,
} from './types.js';
import { CONVERTERS } from './values.js';

export type { ParsedArgs, ParsedFlags, ParseOutcome } from './types.js';

type UsageError = Extract<ParseOutcome, { kind: 'usage-error' }>;

function usage(message: string, command?: CommandName): UsageError {
  return { kind: 'usage-error', message, ...(command !== undefined ? { command } : {}) };
}

const names = (commands: readonly CommandName[]): string =>
  commands.map((command) => `\`${command}\``).join(' and ');

/** One flag read from the argument list: which flag, its raw value, and where to continue. */
type FlagStep =
  | { readonly kind: 'error'; readonly message: string }
  | {
      readonly kind: 'flag';
      readonly spec: FlagSpec;
      readonly raw: string | undefined;
      readonly next: number;
    };

const fail = (message: string): FlagStep => ({ kind: 'error', message });

function valueExample(token: string, spec: FlagSpec | undefined): string {
  if (spec === undefined) return '-j 4';
  const rest = token.slice(2).replace(/^=/, '');
  return spec.kind !== undefined && rest !== ''
    ? `${spec.names[0] ?? ''} ${rest}`
    : (spec.names[0] ?? '');
}

function unknownFlag(name: string, command: CommandName | undefined): string {
  const pool = command === undefined ? FLAGS : flagsForCommand(command);
  const longNames = pool.flatMap((flag) => flag.names.filter((alias) => alias.startsWith('--')));
  const suggestion = name.startsWith('--') ? nearestMatch(name, longNames) : undefined;
  return suggestion === undefined
    ? `unknown flag ${name}`
    : `unknown flag ${name}, did you mean ${suggestion}?`;
}

/** Read the flag at `argv[at]` (which starts with `-`). `command` is undefined before the command. */
function readFlag(argv: readonly string[], at: number, command: CommandName | undefined): FlagStep {
  const token = argv[at] ?? '';
  if (!token.startsWith('--') && token.length > 2) {
    const first = findFlag(token.slice(0, 2));
    if (first !== undefined && token[2] === '=') {
      return fail(
        `${token}: a short flag takes its value as a separate argument (for example \`${token.slice(0, 2)} ${token.slice(3)}\`); \`=\` works with long flags only`,
      );
    }
    return first === undefined
      ? fail(unknownFlag(token, command))
      : fail(
          `${token}: combined short flags are not supported; write each flag and its value separately (for example \`${valueExample(token, first)}\`)`,
        );
  }
  const equals = token.startsWith('--') ? token.indexOf('=') : -1;
  const name = equals > 0 ? token.slice(0, equals) : token;
  const inline = equals > 0 ? token.slice(equals + 1) : undefined;

  const spec = findFlag(name);
  if (spec === undefined) return fail(unknownFlag(name, command));
  if (command === undefined && spec.commands.length < COMMANDS.length) {
    const home = spec.commands[0] ?? 'each';
    return fail(
      `${name} is a flag of ${names(spec.commands)}: write it after the command (limitful ${home} ${name} ...)`,
    );
  }
  if (command !== undefined && !spec.commands.includes(command)) {
    return fail(
      `${name} is not accepted by \`${command}\` (it is a flag of ${names(spec.commands)})`,
    );
  }

  const canonical = canonicalName(spec);
  if (spec.kind === undefined) {
    return inline === undefined
      ? { kind: 'flag', spec, raw: undefined, next: at + 1 }
      : fail(`${canonical} does not take a value`);
  }
  const needs = `${canonical} needs a value ${spec.placeholder ?? ''}`.trimEnd();
  if (inline !== undefined) {
    return inline === '' ? fail(needs) : { kind: 'flag', spec, raw: inline, next: at + 1 };
  }
  const following = argv[at + 1];
  if (following === undefined || following === '--' || following === ':::') return fail(needs);
  return { kind: 'flag', spec, raw: following, next: at + 2 };
}

/** Repeatable flags add up: lists are joined, `--param` names are merged. */
function combine(previous: unknown, next: unknown): unknown {
  if (previous === undefined) return next;
  if (Array.isArray(previous) && Array.isArray(next)) {
    return [...(previous as unknown[]), ...(next as unknown[])];
  }
  return { ...(previous as object), ...(next as object) };
}

const RUNNING: readonly CommandName[] = ['each', 'batch', 'retry'];

function conflicts(values: Readonly<Record<string, unknown>>): string | undefined {
  const given = (id: string): boolean => values[id] !== undefined;
  const splitters = ['null', 'delimiter', 'words'].filter(given).length;
  if (splitters > 1) {
    return '--null, --delimiter and --words are different ways to split inputs: use only one';
  }
  return undefined;
}

function parseCommand(
  command: CommandName,
  rest: readonly string[],
  profileBefore: string | undefined,
): ParseOutcome {
  const values: Record<string, unknown> = {};
  const commandTokens: string[] = [];
  let inputs: string[] | undefined;
  let state: 'flags' | 'command' | 'inputs' = 'flags';

  for (let at = 0; at < rest.length;) {
    const token = rest[at] ?? '';
    if (state === 'inputs') {
      inputs?.push(token);
      at += 1;
    } else if (token === ':::') {
      if (command !== 'each') {
        return usage(
          `::: is not accepted by \`${command}\`: only \`each\` takes inputs after :::`,
          command,
        );
      }
      inputs = [];
      state = 'inputs';
      at += 1;
    } else if (state === 'command') {
      commandTokens.push(token);
      at += 1;
    } else if (token === '--') {
      if (!RUNNING.includes(command)) {
        return usage(`\`${command}\` does not run a command, so -- is not accepted`, command);
      }
      state = 'command';
      at += 1;
    } else if (token.startsWith('-') && token !== '-') {
      const step = readFlag(rest, at, command);
      if (step.kind === 'error') return usage(step.message, command);
      const { spec, raw } = step;
      if (spec.id === 'help') return { kind: 'help', command };
      if (spec.id === 'version') return { kind: 'version' };
      if (spec.kind === undefined) {
        values[spec.id] = true;
      } else {
        const converted = CONVERTERS[spec.kind](raw ?? '');
        if (!converted.ok) return usage(`${canonicalName(spec)}: ${converted.message}`, command);
        values[spec.id] = spec.repeatable
          ? combine(values[spec.id], converted.value)
          : converted.value;
      }
      at = step.next;
    } else {
      return usage(
        `unexpected argument ${JSON.stringify(token)}: put the command to run after -- and inputs after :::`,
        command,
      );
    }
  }

  const problem = conflicts(values);
  if (problem !== undefined) return usage(problem, command);
  if (command === 'retry' && commandTokens.length === 0) {
    return usage('retry needs a command to run: limitful retry [flags] -- command...', command);
  }

  const { param, profile, ...others } = values;
  // The keys come from the flag table and each value from that flag's converter, so this is the
  // `ParsedFlags` shape; it cannot be checked by the compiler because the table is data.
  const flags = others as ParsedFlags;
  const chosenProfile = (profile as string | undefined) ?? profileBefore;
  const parsed: ParsedArgs = {
    command,
    flags,
    overrides: buildOverrides(command, flags),
    retryFlags: buildRetryFlags(flags),
    params: (param as Record<string, string> | undefined) ?? {},
    commandTokens,
    inputs,
    ...(chosenProfile !== undefined ? { profile: chosenProfile } : {}),
  };
  return { kind: 'run', parsed };
}

export function parseArgs(argv: readonly string[]): ParseOutcome {
  let profile: string | undefined;
  for (let at = 0; at < argv.length;) {
    const token = argv[at] ?? '';
    if (token === '--')
      return usage('put the command name before --, for example: limitful each -- ...');
    if (token.startsWith('-') && token !== '-') {
      const step = readFlag(argv, at, undefined);
      if (step.kind === 'error') return usage(step.message);
      if (step.spec.id === 'help') return { kind: 'help' };
      if (step.spec.id === 'version') return { kind: 'version' };
      const converted = CONVERTERS[step.spec.kind ?? 'text'](step.raw ?? '');
      if (!converted.ok) return usage(`${canonicalName(step.spec)}: ${converted.message}`);
      profile = converted.value as string;
      at = step.next;
      continue;
    }
    const command = COMMANDS.find((candidate) => candidate === token);
    if (command === undefined) {
      const near = nearestMatch(token, COMMANDS);
      return usage(
        near === undefined
          ? `unknown command ${JSON.stringify(token)}: the commands are ${COMMANDS.join(', ')}`
          : `unknown command ${JSON.stringify(token)}, did you mean ${near}?`,
      );
    }
    return parseCommand(command, argv.slice(at + 1), profile);
  }
  return usage(`no command given: the commands are ${COMMANDS.join(', ')}`);
}
