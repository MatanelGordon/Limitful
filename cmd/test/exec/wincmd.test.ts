import { describe, expect, it } from 'vitest';
import { buildCmdCommandLine, quoteCmdArg } from '../../src/exec/wincmd.js';

// Pure tests of the cmd.exe argument quoting. The real-process proof is in cmdtargets.test.ts.

describe('quoteCmdArg', () => {
  const ok = (value: string): string => {
    const r = quoteCmdArg(value);
    if (!r.ok) throw new Error(`expected ok for ${JSON.stringify(value)}: ${r.reason}`);
    return r.value;
  };

  it('quotes a plain word so an empty string and a space stay one argument', () => {
    expect(ok('abc')).toBe('"abc"');
    expect(ok('')).toBe('""');
    expect(ok('a b')).toBe('"a b"');
  });

  it('keeps cmd metacharacters inside the quotes', () => {
    expect(ok('a&b|c<d>e^f(g)')).toBe('"a&b|c<d>e^f(g)"');
  });

  it('escapes backslashes before the closing quote', () => {
    expect(ok('tail\\')).toBe('"tail\\\\"');
    expect(ok('two\\\\')).toBe('"two\\\\\\\\"');
  });

  it('neutralises percent signs by stepping out of the quotes with a caret', () => {
    expect(ok('100%')).toBe('"100"^%""');
    expect(ok('%PATH%')).toBe('""^%"PATH"^%""');
  });

  it('refuses every value with a double quote: cmd.exe reads batch arguments twice', () => {
    // After the first parse a caret is gone, so `^&` between quotes becomes a live `&` when the
    // batch file forwards %*. No quoting survives that; the value is refused, never changed.
    for (const value of [
      'say "hi"',
      '"',
      'a"b',
      '"^&echo PWNED^>canary.txt^&"',
      'x"^y"',
      'a\\"b',
    ]) {
      const r = quoteCmdArg(value);
      expect(r.ok, value).toBe(false);
      if (!r.ok) expect(r.reason).toMatch(/double quote/);
    }
  });

  it('refuses line breaks and NUL, which end a cmd command line', () => {
    expect(quoteCmdArg('a\nb').ok).toBe(false);
    expect(quoteCmdArg('a\rb').ok).toBe(false);
    expect(quoteCmdArg('a\0b').ok).toBe(false);
  });
});

describe('buildCmdCommandLine', () => {
  it('joins quoted tokens with spaces', () => {
    const r = buildCmdCommandLine(['C:\\tools\\x.cmd', 'a b', '50%']);
    expect(r).toEqual({ ok: true, value: '"C:\\tools\\x.cmd" "a b" "50"^%""' });
  });

  it('names the offending argument when one cannot be passed', () => {
    const r = buildCmdCommandLine(['x.cmd', 'fine', 'bad\nvalue']);
    expect(r.ok).toBe(false);
    if (!r.ok) expect(r.reason).toMatch(/argument 2/);
  });
});
