import { describe, expect, it } from 'vitest';
import { escapeForShell, ShellEscapeError } from '../../src/exec/escape.js';

describe('escapeForShell', () => {
  it('POSIX shells single-quote and splice embedded single quotes', () => {
    expect(escapeForShell('bash', 'plain')).toBe("'plain'");
    expect(escapeForShell('sh', "it's")).toBe("'it'\\''s'");
    expect(escapeForShell('bash', '')).toBe("''");
    expect(escapeForShell('bash', 'a b $HOME `x` "y" & | ; \\ %')).toBe(
      '\'a b $HOME `x` "y" & | ; \\ %\'',
    );
    expect(escapeForShell('sh', 'line1\nline2')).toBe("'line1\nline2'");
  });

  it('PowerShell single-quotes and doubles embedded single quotes, curly ones included', () => {
    expect(escapeForShell('pwsh', 'plain')).toBe("'plain'");
    expect(escapeForShell('powershell', "it's")).toBe("'it''s'");
    // PowerShell treats the typographic single quotes as quote characters too.
    expect(escapeForShell('pwsh', 'a\u2018b\u2019c\u201Ad\u201Be')).toBe(
      "'a\u2018\u2018b\u2019\u2019c\u201A\u201Ad\u201B\u201Be'",
    );
    expect(escapeForShell('pwsh', '-Force')).toBe("'-Force'");
    expect(escapeForShell('pwsh', '')).toBe("''");
    expect(escapeForShell('pwsh', '$env:X `n "q"')).toBe('\'$env:X `n "q"\'');
  });

  it('refuses, for Windows PowerShell 5.1, the values it would corrupt, and says to use pwsh', () => {
    for (const value of ['', 'say "hi"', '"']) {
      expect(() => escapeForShell('powershell', value), value).toThrow(/pwsh/);
    }
    expect(escapeForShell('pwsh', 'say "hi"')).toBe('\'say "hi"\'');
  });

  it('refuses, for Windows PowerShell 5.1, a value with a space that ends in a backslash', () => {
    // 5.1 wraps it in quotes without doubling the backslash, so it swallows the next argument.
    for (const value of ['C:\\Program Files\\', 'a \\', ' \\', 'a\tb\\', 'a b\\\\']) {
      expect(() => escapeForShell('powershell', value), value).toThrow(/pwsh/);
    }
    expect(escapeForShell('powershell', 'C:\\dir\\')).toBe("'C:\\dir\\'");
    expect(escapeForShell('pwsh', 'C:\\Program Files\\')).toBe("'C:\\Program Files\\'");
  });

  it('refuses a carriage return for bash and sh on Windows, where Git Bash drops it', () => {
    for (const shell of ['bash', 'sh'] as const) {
      expect(() => escapeForShell(shell, 'a\rb', 'win32')).toThrow(/carriage return/);
      expect(escapeForShell(shell, 'a\rb', 'linux')).toBe("'a\rb'");
      expect(escapeForShell(shell, 'a\nb', 'win32')).toBe("'a\nb'");
    }
    expect(escapeForShell('pwsh', 'a\rb', 'win32')).toBe("'a\rb'");
  });

  it('cmd quotes like a .cmd argument and neutralises percent signs', () => {
    expect(escapeForShell('cmd', 'a b')).toBe('"a b"');
    expect(escapeForShell('cmd', '%PATH%')).toBe('""^%"PATH"^%""');
  });

  it('throws ShellEscapeError for a value the shell cannot carry', () => {
    expect(() => escapeForShell('bash', 'a\0b')).toThrow(ShellEscapeError);
    expect(() => escapeForShell('pwsh', 'a\0b')).toThrow(/NUL/);
    expect(() => escapeForShell('cmd', 'a\nb')).toThrow(ShellEscapeError);
    expect(() => escapeForShell('cmd', 'say "hi"')).toThrow(/double quote/);
  });
});
