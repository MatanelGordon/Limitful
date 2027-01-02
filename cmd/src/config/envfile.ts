// `.env`-style files for `env-file`: `KEY=value` lines, `#` comments, quotes, `export` prefix.
// Values are taken literally: there is no `${...}` expansion inside an env file.

import { ConfigError } from './errors.js';

const KEY = /^[A-Za-z_][A-Za-z0-9_]*$/;
const ESCAPES: Readonly<Record<string, string>> = {
  n: '\n',
  r: '\r',
  t: '\t',
  '"': '"',
  '\\': '\\',
};

function fail(file: string, line: number, detail: string): never {
  throw new ConfigError(detail, { file, line });
}

function parseDoubleQuoted(text: string, file: string, line: number): string {
  let output = '';
  for (let i = 1; i < text.length; i += 1) {
    const char = text[i] as string;
    if (char === '\\') {
      const next = text[i + 1];
      if (next === undefined) break;
      output += ESCAPES[next] ?? `\\${next}`;
      i += 1;
    } else if (char === '"') {
      return rejectTrailing(text.slice(i + 1), output, file, line);
    } else {
      output += char;
    }
  }
  return fail(file, line, 'unterminated double-quoted value');
}

function parseSingleQuoted(text: string, file: string, line: number): string {
  const end = text.indexOf("'", 1);
  if (end === -1) return fail(file, line, 'unterminated single-quoted value');
  return rejectTrailing(text.slice(end + 1), text.slice(1, end), file, line);
}

function rejectTrailing(after: string, value: string, file: string, line: number): string {
  const rest = after.trim();
  if (rest !== '' && !rest.startsWith('#')) {
    return fail(file, line, 'unexpected text after the closing quote');
  }
  return value;
}

function parseValue(raw: string, file: string, line: number): string {
  const text = raw.trimStart();
  if (text.startsWith('"')) return parseDoubleQuoted(text, file, line);
  if (text.startsWith("'")) return parseSingleQuoted(text, file, line);
  const comment = text.search(/\s#/);
  return (comment === -1 ? text : text.slice(0, comment)).trim();
}

/** Parse the text of an env file. `file` is only used in error messages. */
export function parseEnvFile(text: string, file: string): Record<string, string> {
  const vars = new Map<string, string>();
  const lines = text.split(/\r?\n/);
  lines.forEach((rawLine, index) => {
    const lineNumber = index + 1;
    const line = rawLine.trim();
    if (line === '' || line.startsWith('#')) return;
    const body = line.startsWith('export ') ? line.slice(7).trimStart() : line;
    const equals = body.indexOf('=');
    if (equals === -1) {
      fail(file, lineNumber, 'expected KEY=value');
    }
    const key = body.slice(0, equals).trim();
    if (!KEY.test(key)) {
      fail(
        file,
        lineNumber,
        'invalid variable name (use letters, digits and _, not starting with a digit)',
      );
    }
    vars.set(key, parseValue(body.slice(equals + 1), file, lineNumber));
  });
  return Object.fromEntries(vars);
}
