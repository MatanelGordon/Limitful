import type {
  ClaimDecision,
  GrantedClaim,
  SynchronizationClaim,
  SynchronizationScope,
} from "../synchronization/types.js";

/** Connects a scheduler to a synchronization scope. */
export type ClaimSource = Readonly<{
  scope: SynchronizationScope;
  /** Answers on this process alone if the scope breaks its contract. */
  fallback: SynchronizationScope;
  /** A concurrency claim ends with its task. A spent rate credit never comes back. */
  heldWhileRunning: boolean;
  describe: (
    job: Readonly<{ id: string; cost: number; attempt: number }>,
    lane: number,
  ) => SynchronizationClaim;
}>;

export type ClaimFailure = (
  operation: "claim" | "release",
  error: unknown,
) => void;

/** Asks the scope, and the local fallback if the scope fails instead of answering. */
export async function requestClaim(
  source: ClaimSource,
  request: SynchronizationClaim,
  signal: AbortSignal,
  onFailure: ClaimFailure,
): Promise<ClaimDecision> {
  const answer = await attempt(() => source.scope.claim(request, { signal }));
  if (answer.ok) return answer.value;
  onFailure("claim", answer.error);
  const local = await source.fallback.claim(request, { signal });
  return local.orThrow();
}

export async function returnClaim(
  source: ClaimSource,
  claim: GrantedClaim,
  onFailure: ClaimFailure,
): Promise<void> {
  const { signal } = new AbortController();
  // The claim came from one of the two, and releasing an unknown claim is harmless.
  const answers = await Promise.all([
    attempt(() => source.scope.release(claim, { signal })),
    attempt(() => source.fallback.release(claim, { signal })),
  ]);
  for (const answer of answers) {
    if (!answer.ok) onFailure("release", answer.error);
  }
}

/** Providers are user code: they may throw or reject although their type forbids it. */
async function attempt<T>(
  call: () => PromiseLike<
    { ok: true; value: T } | { ok: false; error: object }
  >,
): Promise<{ ok: true; value: T } | { ok: false; error: unknown }> {
  try {
    return await call();
  } catch (error) {
    return { ok: false, error };
  }
}
