// Escape one value so the named shell reads it back as exactly that string. Used for the opt-in
// `shell` mode, where the whole command string goes to the shell and only the inputs are escaped.

import { quoteCmdArg } from './wincmd.js';

export type EscapableShell = 'bash' | 'sh' | 'pwsh' | 'powershell' | 'cmd';

/** A value that the chosen shell cannot carry as data (NUL, or a line break for cmd.exe). */
export class ShellEscapeError extends Error {
  override readonly name = 'ShellEscapeError';
}

/** PowerShell ends a single-quoted string at any of these four quote characters. */
const POWERSHELL_QUOTES = /['\u2018\u2019\u201A\u201B]/g;

export function escapeForShell(shell: EscapableShell, value: string): string {
  if (value.includes('\0')) {
    throw new ShellEscapeError(
      `the value ${JSON.stringify(value)} contains a NUL character, which no shell can take`,
    );
  }
  switch (shell) {
    case 'bash':
    case 'sh':
      return `'${value.replaceAll("'", "'\\''")}'`;
    case 'powershell':
      // Windows PowerShell 5.1 strips embedded double quotes and drops an empty string when it
      // passes arguments to a program; the loss happens after any quoting, so refuse instead.
      if (value === '' || value.includes('"')) {
        throw new ShellEscapeError(
          `the value ${JSON.stringify(value)} cannot be passed through Windows PowerShell 5.1 ` +
            '(it drops empty values and double quotes before a program starts); use --shell pwsh',
        );
      }
      return `'${value.replace(POWERSHELL_QUOTES, (quote) => quote + quote)}'`;
    case 'pwsh':
      return `'${value.replace(POWERSHELL_QUOTES, (quote) => quote + quote)}'`;
    case 'cmd': {
      const quoted = quoteCmdArg(value);
      if (!quoted.ok) throw new ShellEscapeError(quoted.reason);
      return quoted.value;
    }
  }
}
