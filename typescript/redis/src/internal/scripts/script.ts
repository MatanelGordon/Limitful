/** One Limitful Lua script. Redis runs each script as a single atomic step. */
export type RedisScript = Readonly<{
  name: string;
  source: string;
  /** SHA-1 of `source`, for `EVALSHA`. */
  sha1: string;
}>;

/**
 * The digest is written down instead of computed, so that no runtime needs a
 * crypto module. A wrong digest only costs speed, and a test compares them.
 */
export const defineScript = (
  name: string,
  sha1: string,
  source: string,
): RedisScript => Object.freeze({ name, source: source.trim(), sha1 });
