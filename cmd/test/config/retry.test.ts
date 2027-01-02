// README "limitful retry" and "[[retry]]": which settings apply to a run.

import { describe, expect, it } from 'vitest';
import { ConfigError } from '../../src/config/errors.js';
import { selectRetry } from '../../src/config/retry.js';
import type { ResolvedConfig } from '../../src/config/types.js';
import { resolve } from './helpers.js';

const PATIENT = [
  '[[retry]]',
  'id = "patient"',
  'attempts = 5',
  'delay = "1s"',
  'backoff = "exponential"',
  'max-delay = "8s"',
  'retry-on = [1, 75]',
].join('\n');
const QUICK = '[[retry]]\nid = "quick"\nattempts = 2';
const BARE = '[[retry]]\nid = "bare"';

function configOf(...blocks: string[]): ResolvedConfig {
  return resolve({ project: blocks.join('\n') }).config;
}

describe('selectRetry: each and batch (defaultAttempts 1)', () => {
  it('returns nothing when no entry is attached and no flag is given', () => {
    expect(selectRetry(configOf(PATIENT), { defaultAttempts: 1 })).toBeUndefined();
    expect(selectRetry(configOf(), { defaultAttempts: 1, flags: {} })).toBeUndefined();
  });

  it('returns the attached entry as it is', () => {
    expect(selectRetry(configOf(PATIENT, QUICK), { retryId: 'quick', defaultAttempts: 1 })).toEqual(
      {
        id: 'quick',
        attempts: 2,
        backoff: 'fixed',
      },
    );
  });

  it('an attached entry without attempts means 1', () => {
    expect(selectRetry(configOf(BARE), { retryId: 'bare', defaultAttempts: 1 })?.attempts).toBe(1);
  });

  it('lets flags override single keys of the attached entry', () => {
    const policy = selectRetry(configOf(PATIENT), {
      retryId: 'patient',
      defaultAttempts: 1,
      flags: { attempts: 2, delayMs: 500, backoff: 'fixed', maxDelayMs: 900, retryOn: [3] },
    });
    expect(policy).toEqual({
      id: 'patient',
      attempts: 2,
      delayMs: 500,
      backoff: 'fixed',
      maxDelayMs: 900,
      retryOn: [3],
    });
  });

  it('keeps the entry values a flag does not mention', () => {
    const policy = selectRetry(configOf(PATIENT), {
      retryId: 'patient',
      defaultAttempts: 1,
      flags: { attempts: 3 },
    });
    expect(policy).toMatchObject({
      attempts: 3,
      delayMs: 1000,
      backoff: 'exponential',
      retryOn: [1, 75],
    });
  });

  it('builds an anonymous policy from flags when nothing is attached', () => {
    const policy = selectRetry(configOf(), {
      defaultAttempts: 1,
      flags: { attempts: 3, delayMs: 200, backoff: 'exponential', retryOn: [75] },
    });
    expect(policy).toEqual({
      attempts: 3,
      delayMs: 200,
      backoff: 'exponential',
      retryOn: [75],
    });
    expect(policy?.id).toBeUndefined();
  });

  it('gives a policy of one attempt for a delay flag alone, so the host can see it does not retry', () => {
    expect(selectRetry(configOf(), { defaultAttempts: 1, flags: { delayMs: 10 } })).toEqual({
      attempts: 1,
      delayMs: 10,
      backoff: 'fixed',
    });
  });

  it('rejects an unknown retry id, listing the known ones', () => {
    expect(() =>
      selectRetry(configOf(PATIENT, QUICK), { retryId: 'nope', defaultAttempts: 1 }),
    ).toThrow(/unknown retry id "nope" \(known: "patient", "quick"\)/);
    expect(() => selectRetry(configOf(), { retryId: 'nope', defaultAttempts: 1 })).toThrow(
      /no \[\[retry\]\] entry is defined/,
    );
  });
});

describe('selectRetry: the retry command (defaultAttempts 3, pickOnly)', () => {
  const retryCommand = { defaultAttempts: 3, pickOnly: true } as const;

  it('uses --retry-id first', () => {
    expect(selectRetry(configOf(PATIENT, QUICK), { ...retryCommand, retryId: 'quick' })?.id).toBe(
      'quick',
    );
  });

  it('uses the only entry when there is exactly one', () => {
    expect(selectRetry(configOf(QUICK), retryCommand)).toMatchObject({ id: 'quick', attempts: 2 });
  });

  it('an only entry without attempts takes the command default of 3', () => {
    expect(selectRetry(configOf(BARE), retryCommand)).toMatchObject({ id: 'bare', attempts: 3 });
    expect(selectRetry(configOf(BARE), { ...retryCommand, retryId: 'bare' })?.attempts).toBe(3);
  });

  it('falls back to the built-in policy with 3 attempts when there is no entry', () => {
    expect(selectRetry(configOf(), retryCommand)).toEqual({ attempts: 3, backoff: 'fixed' });
  });

  it('several entries and no id is a configuration error', () => {
    expect(() => selectRetry(configOf(PATIENT, QUICK), retryCommand)).toThrow(ConfigError);
    expect(() => selectRetry(configOf(PATIENT, QUICK), retryCommand)).toThrow(
      /2 \[\[retry\]\] entries.*--retry-id.*"patient", "quick"/,
    );
  });

  it('applies flags over the chosen entry or the built-in policy', () => {
    expect(
      selectRetry(configOf(), {
        ...retryCommand,
        flags: { attempts: 5, delayMs: 2000, backoff: 'exponential' },
      }),
    ).toEqual({
      attempts: 5,
      delayMs: 2000,
      backoff: 'exponential',
    });
    expect(
      selectRetry(configOf(QUICK), { ...retryCommand, flags: { retryOn: [75] } }),
    ).toMatchObject({
      attempts: 2,
      retryOn: [75],
    });
  });
});

describe('selectRetry: validation of the combined settings', () => {
  it('requires a delay for exponential backoff, from a flag or the entry', () => {
    expect(() =>
      selectRetry(configOf(), { defaultAttempts: 3, flags: { backoff: 'exponential' } }),
    ).toThrow(/backoff "exponential" needs a `delay`/);
    expect(
      selectRetry(configOf(PATIENT), {
        retryId: 'patient',
        defaultAttempts: 1,
        flags: { backoff: 'exponential' },
      })?.backoff,
    ).toBe('exponential');
  });

  it('rejects attempts below 1 and a max-delay shorter than the delay', () => {
    expect(() => selectRetry(configOf(), { defaultAttempts: 1, flags: { attempts: 0 } })).toThrow(
      /at least 1/,
    );
    expect(() =>
      selectRetry(configOf(), {
        defaultAttempts: 1,
        flags: { attempts: 2, delayMs: 5000, backoff: 'exponential', maxDelayMs: 1000 },
      }),
    ).toThrow(/max-delay/);
  });

  it('rejects an empty or non-failure retry-on', () => {
    expect(() =>
      selectRetry(configOf(), { defaultAttempts: 1, flags: { attempts: 2, retryOn: [] } }),
    ).toThrow(ConfigError);
    expect(() =>
      selectRetry(configOf(), { defaultAttempts: 1, flags: { attempts: 2, retryOn: [0] } }),
    ).toThrow(ConfigError);
  });
});
