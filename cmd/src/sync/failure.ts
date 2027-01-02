// What `status` says when it cannot read a sync: the kind of failure, never the address. An error
// text can hold a host and port (an internal address) or even a url, so it is not shown.

import { ConfigError } from '../config/index.js';

const KINDS: readonly (readonly [RegExp, string])[] = [
  [/ECONNREFUSED|refused/i, 'connection refused'],
  [/timed? ?out|timeout|no answer within|ETIMEDOUT/i, 'timed out'],
  [/WRONGPASS|NOAUTH|NOPERM|\bAUTH\b|authentication/i, 'authentication failed'],
  [/ENOTFOUND|EAI_AGAIN|getaddrinfo/i, 'host not found'],
  [/ECONNRESET|EPIPE|closed|connection (lost|dropped)|reset/i, 'connection lost'],
];

export function classifyFailure(error: unknown): string {
  if (error instanceof ConfigError) return 'invalid url';
  const text = error instanceof Error ? error.message : String(error);
  for (const [pattern, kind] of KINDS) if (pattern.test(text)) return kind;
  return 'connection failed';
}
