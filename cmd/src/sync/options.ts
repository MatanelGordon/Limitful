// The choices the docs leave open (docs/subsystems/redis-synchronization.md "Defaults"). All of them
// are options, so a caller or a test can change them.

export const SYNC_DEFAULTS = {
  /** D-208: a backend call that does not answer in time means the backend is down. */
  callTimeoutMs: 500,
  /** How often a process refreshes its membership. Choice: the docs name no value. */
  heartbeatMs: 5_000,
  /** A member not seen for this long is pruned with its claims. Choice: four heartbeats. */
  staleMs: 20_000,
  /** How often a loose sync re-reads the live machines ("about once a minute"). */
  sampleMs: 60_000,
  /** After a denial, when to ask again if the backend cannot say. */
  denyRetryMs: 100,
  /** Reconnect backoff while degraded: doubles from the base up to the cap, never a tight loop. */
  retryBaseMs: 1_000,
  retryMaxMs: 30_000,
} as const;

export type SyncOptions = { -readonly [K in keyof typeof SYNC_DEFAULTS]?: number };
