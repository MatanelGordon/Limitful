import { expect } from 'vitest';
import { parseArgs, type ParsedArgs } from '../../src/args/parse.js';

/** Parse and require a runnable command. */
export function parseOk(...argv: string[]): ParsedArgs {
  const outcome = parseArgs(argv);
  if (outcome.kind !== 'run') {
    throw new Error(
      `expected a runnable command, got ${outcome.kind}${
        outcome.kind === 'usage-error' ? `: ${outcome.message}` : ''
      }`,
    );
  }
  return outcome.parsed;
}

/** Parse and require a usage error; returns its message. */
export function parseFail(...argv: string[]): string {
  const outcome = parseArgs(argv);
  expect(outcome.kind, `expected a usage error for: ${argv.join(' ')}`).toBe('usage-error');
  return outcome.kind === 'usage-error' ? outcome.message : '';
}
