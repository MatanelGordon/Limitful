import type {
  SynchronizationMode,
  SynchronizationSnapshot,
} from "../../synchronization/types.js";

/** From the weakest promise to the strongest. */
const MODES: readonly SynchronizationMode[] = [
  "in-process",
  "loose",
  "accurate",
];

/** What holds for both of two limits. One without a scope says nothing. */
export function combineSynchronization(
  a: SynchronizationSnapshot,
  b: SynchronizationSnapshot,
): SynchronizationSnapshot {
  if (a.type === "none") return b;
  if (b.type === "none") return a;
  return Object.freeze({
    type: "coordinated",
    mode: MODES.indexOf(a.mode) < MODES.indexOf(b.mode) ? a.mode : b.mode,
    health: a.health === "degraded" ? "degraded" : b.health,
    instances: a.instances === b.instances ? a.instances : undefined,
  });
}
