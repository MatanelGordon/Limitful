/** A short random string. It identifies an instance; it is not a secret. */
function randomPart(): string {
  const words = crypto.getRandomValues(new Uint32Array(2));
  return Array.from(words, (word) => word.toString(36)).join("");
}

/** Creates IDs that stay unique across processes, as `<prefix>-<random>-<n>`. */
export function createIdSource(prefix: string): () => string {
  const base = `${prefix}-${randomPart()}`;
  let count = 0;
  return () => `${base}-${++count}`;
}

export const createId = (prefix: string): string => `${prefix}-${randomPart()}`;

/** Counts from 1. */
export function createCounter(): () => number {
  let count = 0;
  return () => ++count;
}
