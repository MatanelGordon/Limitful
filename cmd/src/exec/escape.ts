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

/**
 * `platform` matters only where a shell's own behaviour differs by system: Git Bash on Windows
 * (the only bash there) drops a carriage return from its arguments.
 */
export function escapeForShell(
  shell: EscapableShell,
  value: string,
  platform: NodeJS.Platform = process.platform,
): string {
  if (value.includes('\0')) {
    throw new ShellEscapeError(
      `the value ${JSON.stringify(value)} contains a NUL character, which no shell can take`,
    );
  }
  switch (shell) {
    case 'bash':
    case 'sh':
      if (platform === 'win32' && value.includes('\r')) {
        throw new ShellEscapeError(
          `the value ${JSON.stringify(value)} contains a carriage return, which Git Bash drops; ` +
            'use --shell pwsh, or remove the carriage return',
        );
      }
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
      // It also wraps a value with a space in quotes without doubling a trailing backslash, which
      // then swallows the next argument.
      if (/[ \t]/.test(value) && value.endsWith('\\')) {
        throw new ShellEscapeError(
          `the value ${JSON.stringify(value)} cannot be passed through Windows PowerShell 5.1 ` +
            '(a value with a space that ends in a backslash swallows the next argument); use --shell pwsh',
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
