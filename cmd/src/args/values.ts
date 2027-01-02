// Turning the text after a flag into a checked value. Every converter is a pure function and
// returns either the value or a message that says what was expected.

import { parseDuration, RESERVED_PARAM_NAMES, type ShellName } from '../config/index.js';
import type { ValueKind } from './flags.js';

export type Conv<T> =
  { readonly ok: true; readonly value: T } | { readonly ok: false; readonly message: string };

const ok = <T>(value: T): Conv<T> => ({ ok: true, value });
const fail = (message: string): Conv<never> => ({ ok: false, message });
const show = (text: string): string => JSON.stringify(text);

export const SHELL_NAMES: readonly ShellName[] = [
  'bash',
  'sh',
  'pwsh',
  'powershell',
  'cmd',
  'auto',
  'none',
];
export const SHELL_LIST = 'bash, sh, pwsh, powershell, cmd, auto or none';

const RATE = /^([1-9]\d*)\/(s|m)$/;
const NAME = /^[A-Za-z0-9_-]+$/;

function int(raw: string): Conv<number> {
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(Number(raw)) || Number(raw) < 1) {
    return fail(`expected a whole number of 1 or more, got ${show(raw)}`);
  }
  return ok(Number(raw));
}

function duration(raw: string): Conv<number> {
  try {
    return ok(parseDuration(raw));
  } catch (error) {
    return fail(error instanceof Error ? error.message : String(error));
  }
}

function durationOrOff(raw: string): Conv<number | 'off'> {
  return raw === 'off' ? ok('off') : duration(raw);
}

function rate(raw: string): Conv<string> {
  return RATE.test(raw)
    ? ok(raw)
    : fail(`expected <n>/s or <n>/m with n of 1 or more (for example 10/s), got ${show(raw)}`);
}

function nonEmpty(what: string): (raw: string) => Conv<string> {
  return (raw) => (raw === '' ? fail(`${what} must not be empty`) : ok(raw));
}

function shell(raw: string): Conv<ShellName> {
  const found = SHELL_NAMES.find((name) => name === raw);
  return found === undefined
    ? fail(`unknown shell ${show(raw)}: use one of ${SHELL_LIST}`)
    : ok(found);
}

function backoff(raw: string): Conv<'fixed' | 'exponential'> {
  return raw === 'fixed' || raw === 'exponential'
    ? ok(raw)
    : fail(`expected fixed or exponential, got ${show(raw)}`);
}

function exitCodes(raw: string): Conv<readonly number[]> {
  const codes: number[] = [];
  for (const part of raw.split(',')) {
    if (!/^\d+$/.test(part) || !Number.isSafeInteger(Number(part)) || Number(part) < 1) {
      return fail(
        `expected exit codes of 1 or more, separated by commas (for example 1,75), got ${show(raw)}`,
      );
    }
    codes.push(Number(part));
  }
  return ok(codes);
}

function param(raw: string): Conv<Readonly<Record<string, string>>> {
  const at = raw.indexOf('=');
  if (at < 0) return fail(`expected name=value, got ${show(raw)}`);
  const name = raw.slice(0, at);
  if (name === '') return fail(`expected name=value with a name before the =, got ${show(raw)}`);
  if (!NAME.test(name)) {
    return fail(`invalid parameter name ${show(name)}: use letters, digits, "_" and "-"`);
  }
  if (RESERVED_PARAM_NAMES.includes(name)) {
    return fail(
      `"${name}" is reserved: {name} and {1}...{9} are the input and its fields, so it cannot be a parameter name`,
    );
  }
  return ok({ [name]: raw.slice(at + 1) });
}

const ESCAPES: Readonly<Record<string, string>> = {
  n: '\n',
  t: '\t',
  r: '\r',
  '0': '\0',
  '\\': '\\',
};

/** `\n`, `\t`, `\r`, `\0` and `\\` become the character; any other backslash stays as written. */
export function decodeEscapes(text: string): string {
  return text.replace(/\\([ntr0\\])/g, (_match, code: string) => ESCAPES[code] ?? `\\${code}`);
}

function delimiter(raw: string): Conv<string> {
  const decoded = decodeEscapes(raw);
  return decoded === '' ? fail('the delimiter must not be empty') : ok(decoded);
}

function separator(raw: string): Conv<string> {
  return raw === '' ? fail('the separator must not be empty') : ok(raw);
}

export const CONVERTERS: Readonly<Record<ValueKind, (raw: string) => Conv<unknown>>> = {
  int,
  duration,
  'duration-or-off': durationOrOff,
  rate,
  text: nonEmpty('the value'),
  path: nonEmpty('the file name'),
  shell,
  backoff,
  'exit-codes': exitCodes,
  param,
  delimiter,
  separator,
  glob: (raw) => (raw === '' ? fail('the glob must not be empty') : ok([raw])),
  id: nonEmpty('the id'),
};
