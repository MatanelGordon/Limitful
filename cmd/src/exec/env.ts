// Process environments as plain values. Windows treats variable names case-insensitively
// (`Path` and `PATH` are the same variable), so merging must not leave two entries.

export type Env = Readonly<Record<string, string | undefined>>;

const isWindows = (platform: NodeJS.Platform): boolean => platform === 'win32';

/** The variable's value, looking names up case-insensitively on Windows. */
export function getEnv(env: Env, name: string, platform: NodeJS.Platform): string | undefined {
  if (!isWindows(platform)) return env[name];
  const wanted = name.toUpperCase();
  for (const [key, value] of Object.entries(env)) {
    if (key.toUpperCase() === wanted) return value;
  }
  return undefined;
}

/** The parent environment plus `extra`; `extra` wins, and undefined values are dropped. */
export function mergeEnv(
  parent: Env,
  extra: Env | undefined,
  platform: NodeJS.Platform,
): Record<string, string> {
  const merged = new Map<string, { key: string; value: string }>();
  const fold = (name: string): string => (isWindows(platform) ? name.toUpperCase() : name);
  for (const source of [parent, extra ?? {}]) {
    for (const [key, value] of Object.entries(source)) {
      if (value === undefined) continue;
      const slot = fold(key);
      // The later source's spelling of the name replaces the earlier one.
      merged.delete(slot);
      merged.set(slot, { key, value });
    }
  }
  return Object.fromEntries([...merged.values()].map(({ key, value }) => [key, value]));
}
