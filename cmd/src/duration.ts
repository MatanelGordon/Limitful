// Durations in `limitful.toml` and on the command line: a number plus `ms`, `s`, `m` or `h`.

const UNIT_MS = { ms: 1, s: 1000, m: 60_000, h: 3_600_000 } as const;
type Unit = keyof typeof UNIT_MS;

const DURATION = /^(\d+(?:\.\d+)?)(ms|s|m|h)$/;

/** Parse `30s`, `2m`, `200ms`, `1.5h` to milliseconds. Strict: the unit is required. */
export function parseDuration(text: string): number {
  const match = DURATION.exec(text);
  if (match === null) {
    throw new RangeError(
      `invalid duration ${JSON.stringify(text)}: write a number and a unit, one of ms, s, m, or h (for example "30s")`,
    );
  }
  const amount = Number(match[1]);
  const unit = match[2] as Unit;
  const ms = Math.round(amount * UNIT_MS[unit]);
  if (!Number.isSafeInteger(ms) || (amount > 0 && ms === 0)) {
    throw new RangeError(
      `invalid duration ${JSON.stringify(text)}: must be a whole number of milliseconds`,
    );
  }
  return ms;
}

/** Format milliseconds with the largest unit that divides them evenly (`120000` -> `2m`). */
export function formatDuration(ms: number): string {
  if (!Number.isSafeInteger(ms) || ms < 0) {
    throw new RangeError(
      `cannot format ${String(ms)} as a duration: expected whole milliseconds >= 0`,
    );
  }
  if (ms === 0) return '0ms';
  if (ms % UNIT_MS.h === 0) return `${String(ms / UNIT_MS.h)}h`;
  if (ms % UNIT_MS.m === 0) return `${String(ms / UNIT_MS.m)}m`;
  if (ms % UNIT_MS.s === 0) return `${String(ms / UNIT_MS.s)}s`;
  return `${String(ms)}ms`;
}
