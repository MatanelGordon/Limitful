import { describe, expect, it } from 'vitest';
import { parseEnvFile } from '../../src/config/envfile.js';

describe('parseEnvFile', () => {
  it('reads KEY=value lines, comments and blanks', () => {
    const text = '# comment\n\nA=1\nB = two words \n  C=3  # trailing\n';
    expect(parseEnvFile(text, 'x.env')).toEqual({ A: '1', B: 'two words', C: '3' });
  });

  it('handles quotes and escapes', () => {
    const text = [
      'D="double # not a comment"',
      "S='single $HOME \\n literal'",
      'E="line1\\nline2 \\"q\\" \\\\"',
      'F=""',
    ].join('\n');
    expect(parseEnvFile(text, 'x.env')).toEqual({
      D: 'double # not a comment',
      S: 'single $HOME \\n literal',
      E: 'line1\nline2 "q" \\',
      F: '',
    });
  });

  it('accepts an export prefix and CRLF line endings', () => {
    expect(parseEnvFile('export A=1\r\nB=2\r\n', 'x.env')).toEqual({ A: '1', B: '2' });
  });

  it('lets a later duplicate win', () => {
    expect(parseEnvFile('A=1\nA=2', 'x.env')).toEqual({ A: '2' });
  });

  it('keeps an equals sign inside the value', () => {
    expect(parseEnvFile('URL=redis://h?a=b', 'x.env')).toEqual({ URL: 'redis://h?a=b' });
  });

  it('reports the line of a malformed entry', () => {
    expect(() => parseEnvFile('A=1\nnot a pair\n', '/p/x.env')).toThrow(/x\.env:2/);
    expect(() => parseEnvFile('1BAD=1', 'x.env')).toThrow(/x\.env:1/);
    expect(() => parseEnvFile('A="unterminated', 'x.env')).toThrow(/x\.env:1/);
  });
});
