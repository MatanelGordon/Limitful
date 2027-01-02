/**
 * How many seeds a random test runs. `LIMITFUL_SEEDS` raises the number for a
 * local run: `LIMITFUL_SEEDS=2000 npx vitest run --root main --no-coverage`.
 */
const asked = Number(
  (
    globalThis as unknown as {
      process?: { env: Record<string, string | undefined> };
    }
  ).process?.env["LIMITFUL_SEEDS"] ?? 0,
);

export const seedCount = (usual: number): number => Math.max(usual, asked || 0);

export const seedList = (usual: number): number[] =>
  Array.from({ length: seedCount(usual) }, (_, index) => index + 1);

/** A test timeout that grows with the number of seeds. */
export const seedTimeout = (usual: number, ms = 30_000): number =>
  ms * Math.ceil(seedCount(usual) / usual);
