/**
 * Every key of one `keyPrefix`.
 *
 * Membership and plain claims are used on their own, so they get no hash tag
 * and spread over a cluster naturally. Grouped claims and throughput limits
 * need two keys in one script, so those share a tag made of prefix and scope.
 */
export type Keys = Readonly<{
  members: string;
  /** Claims of a scope's plain concurrency limit. */
  claims: (scope: string) => readonly [string];
  /** Claims of one group, and of all groups of the scope. */
  groupedClaims: (scope: string, group: string) => readonly [string, string];
  /** State and reservation log of a scope's throughput limit. */
  rate: (scope: string) => readonly [string, string, string];
}>;

/** Separates a scope name from the prefix. A prefix must not contain it. */
export const SCOPE_SEGMENT = "claims-of";

export function keysFor(prefix: string): Keys {
  const tagged = (scope: string) => `${prefix}:{${prefix}:${escape(scope)}}`;
  return Object.freeze<Keys>({
    members: `${prefix}:members`,
    claims: (scope) => [`${prefix}:${SCOPE_SEGMENT}:${escape(scope)}`],
    groupedClaims: (scope, group) => [
      `${tagged(scope)}:group:${group}`,
      `${tagged(scope)}:groups`,
    ],
    rate: (scope) => [
      `${tagged(scope)}:rate`,
      `${tagged(scope)}:rate:log`,
      `${tagged(scope)}:rate:rules`,
    ],
  });
}

/** Braces in a scope name would otherwise move or end the hash tag. */
const escape = (scope: string): string =>
  scope.replace(/[%{}]/g, encodeURIComponent);
