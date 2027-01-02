import { describe, expect, it } from 'vitest';
import { expandString, InterpolationError } from '../../src/config/interpolate.js';

const lookup = (vars: Record<string, string>) => (name: string) => vars[name];

describe('expandString', () => {
  const vars = { HOST: 'db', EMPTY: '', PORT: '6379' };

  it('returns plain text unchanged and reports no change', () => {
    expect(expandString('hello', lookup(vars))).toEqual({ value: 'hello', changed: false });
  });

  it('expands ${NAME}', () => {
    expect(expandString('redis://${HOST}:${PORT}/0', lookup(vars))).toEqual({
      value: 'redis://db:6379/0',
      changed: true,
    });
  });

  it('allows an empty but set variable in the plain form', () => {
    expect(expandString('a${EMPTY}b', lookup(vars)).value).toBe('ab');
  });

  it('fails on an unset variable and names it', () => {
    expect(() => expandString('${NOPE}', lookup(vars))).toThrow(InterpolationError);
    expect(() => expandString('x ${NOPE}', lookup(vars))).toThrow(/NOPE/);
  });

  it('uses the fallback when unset or empty', () => {
    expect(expandString('${NOPE:-dflt}', lookup(vars)).value).toBe('dflt');
    expect(expandString('${EMPTY:-dflt}', lookup(vars)).value).toBe('dflt');
    expect(expandString('${HOST:-dflt}', lookup(vars)).value).toBe('db');
    expect(expandString('${NOPE:-https://api.example.com}', lookup(vars)).value).toBe(
      'https://api.example.com',
    );
    expect(expandString('${NOPE:-}', lookup(vars)).value).toBe('');
  });

  it('fails with the caller message on ${NAME:?message} when unset or empty', () => {
    expect(() => expandString('${NOPE:?set NOPE first}', lookup(vars))).toThrow(/set NOPE first/);
    expect(() => expandString('${EMPTY:?must not be empty}', lookup(vars))).toThrow(
      /must not be empty/,
    );
    expect(expandString('${HOST:?unused}', lookup(vars)).value).toBe('db');
  });

  it('turns $$ into a literal $', () => {
    expect(expandString('cost $$5', lookup(vars))).toEqual({ value: 'cost $5', changed: true });
    expect(expandString('$${HOST}', lookup(vars)).value).toBe('${HOST}');
  });

  it('leaves a lone $ alone', () => {
    expect(expandString('a $ b $1', lookup(vars))).toEqual({ value: 'a $ b $1', changed: false });
  });

  it('never expands the result again', () => {
    expect(expandString('${A}', lookup({ A: '${HOST}' })).value).toBe('${HOST}');
    // A fallback is literal text up to the first `}`; it is not expanded.
    expect(expandString('${A:-${HOST}}', lookup({ HOST: 'db' })).value).toBe('${HOST}');
  });

  it('rejects unterminated and malformed references', () => {
    expect(() => expandString('${HOST', lookup(vars))).toThrow(InterpolationError);
    expect(() => expandString('${}', lookup(vars))).toThrow(InterpolationError);
    expect(() => expandString('${1BAD}', lookup(vars))).toThrow(InterpolationError);
    expect(() => expandString('${HOST:x}', lookup(vars))).toThrow(InterpolationError);
  });

  it('exposes the variable name on the error', () => {
    try {
      expandString('${NOPE}', lookup(vars));
      expect.unreachable();
    } catch (error) {
      expect((error as InterpolationError).variable).toBe('NOPE');
    }
  });
});
