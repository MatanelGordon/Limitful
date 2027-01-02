// Looking up environment variables the way the platform does: case-insensitively on Windows.

import type { Env, Platform } from './files.js';

export function makeEnvLookup(env: Env, platform: Platform): (name: string) => string | undefined {
  if (platform !== 'win32') return (name) => env[name];
  const upper = new Map<string, string>();
  for (const [key, value] of Object.entries(env)) {
    if (value !== undefined) upper.set(key.toUpperCase(), value);
  }
  return (name) => env[name] ?? upper.get(name.toUpperCase());
}

/** `rate-controller` -> `RATE_CONTROLLER`, `my.id` -> `MY_ID`. */
export function upperSnake(text: string): string {
  return text.replaceAll(/[^A-Za-z0-9]+/g, '_').toUpperCase();
}

/** Names of all variables defined, upper-cased on Windows so prefixes match. */
export function envNames(env: Env, platform: Platform): string[] {
  return Object.entries(env)
    .filter(([, value]) => value !== undefined)
    .map(([name]) => (platform === 'win32' ? name.toUpperCase() : name));
}
