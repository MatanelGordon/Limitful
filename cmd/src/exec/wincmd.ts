// Quoting for `cmd.exe /d /s /c "<line>"`, used for Windows `.cmd`/`.bat` targets and for
// `--shell cmd`. cmd parses the line itself, so the tool must build it so that every argument
// survives as ONE argument and nothing in a value is ever executed.
//
// Strategy (verified with real `.cmd` targets that forward `%*`, `%1` and `"%~1"`):
//  - Wrap each argument in double quotes, escaped for the C runtime that starts the target
//    (`"` -> `\"`, backslashes before a quote or the end are doubled). Inside quotes cmd treats
//    `& | < > ^ ( )` as text.
//  - `%` is expanded by cmd even inside quotes, so a `%` steps out of the quotes and is escaped
//    with a caret (`100%` -> `"100"^%""`). Unknown variables are left as text, so `^%` is safe.
//  - A value containing a double quote is REFUSED, never altered. cmd reads a batch file's
//    arguments twice (once for the command line, again when the file forwards `%*` or `%1`):
//    the first pass consumes carets, so `"^&calc^&"` turns into a live `&` on the second.
//    Quoting cannot survive that, so there is no safe spelling of an embedded quote.
//  - Line breaks and NUL end a cmd line; they are refused too.

export type QuoteResult =
  { readonly ok: true; readonly value: string } | { readonly ok: false; readonly reason: string };

/** Characters cmd treats as operators when they are outside quotes. */
const OPERATORS = new Set(['&', '|', '<', '>', '(', ')', '^']);

/** Last line of defence: inspect the finished line the way cmd reads it. Returns why it is unsafe. */
function unsafeReason(line: string): string | null {
  let inQuotes = false;
  for (let i = 0; i < line.length; i += 1) {
    const ch = line.charAt(i);
    if (ch === '\n' || ch === '\r' || ch === '\0') {
      return 'it contains a line break or NUL, which cmd.exe cannot take in a command line';
    }
    if (ch === '"') {
      inQuotes = !inQuotes;
    } else if (inQuotes) {
      if (ch === '%') return 'a percent sign inside quotes would be expanded by cmd.exe';
    } else if (ch === '^') {
      i += 1; // the next character is escaped, whatever it is
    } else if (OPERATORS.has(ch)) {
      return `cmd.exe would treat the embedded quote plus "${ch}" as a command operator`;
    } else if (ch === '%') {
      return 'an unescaped percent sign would be expanded by cmd.exe';
    }
  }
  return inQuotes ? 'it has an embedded quote that leaves a quote open for cmd.exe' : null;
}

function cRuntimeQuote(value: string): string {
  const escaped = value.replace(/(\\*)"/g, '$1$1\\"').replace(/(\\+)$/, '$1$1');
  return `"${escaped}"`;
}

/** Quote one argument for a cmd.exe command line, or say why it cannot be passed safely. */
export function quoteCmdArg(value: string): QuoteResult {
  if (value.includes('"')) {
    return {
      ok: false,
      reason: `the value ${JSON.stringify(value)} contains a double quote, which cannot be passed safely through cmd.exe`,
    };
  }
  const line = cRuntimeQuote(value).replace(/%/g, '"^%"');
  const reason = unsafeReason(line);
  if (reason !== null) {
    return { ok: false, reason: `the value ${JSON.stringify(value)} cannot be passed: ${reason}` };
  }
  return { ok: true, value: line };
}

/** Quote the command and its arguments and join them; arguments are numbered from 1. */
export function buildCmdCommandLine(tokens: readonly string[]): QuoteResult {
  const quoted: string[] = [];
  for (const [index, token] of tokens.entries()) {
    const result = quoteCmdArg(token);
    if (!result.ok) {
      const what = index === 0 ? 'the command' : `argument ${String(index)}`;
      return { ok: false, reason: `${what}: ${result.reason}` };
    }
    quoted.push(result.value);
  }
  return { ok: true, value: quoted.join(' ') };
}
