import type { Duration } from "../../duration.js";
import type {
  ClaimDecision,
  GrantedClaim,
} from "../../synchronization/types.js";

/** The shortest wait between two claims, so that an eager scope cannot cause a busy loop. */
export const SHORTEST_DELAY = 1;

type Fields = Readonly<Record<string, unknown>>;

/** Reads the answer to a claim. Throws the scope's error, or one that says what is wrong. */
export function readDecision(answer: unknown): ClaimDecision {
  const decision = fieldsOf(readResult(answer)["value"]);
  if (decision["type"] === "granted") {
    if (typeof decision["claim"] === "object" && decision["claim"] !== null) {
      return { type: "granted", claim: decision["claim"] as GrantedClaim };
    }
  } else if (decision["type"] === "denied") {
    const { delay, type } = fieldsOf(decision["retry"]);
    if (type === "when-signalled") return { type: "denied", retry: { type } };
    if (type === "after" && Number.isFinite(delay)) {
      const wait = Math.max(SHORTEST_DELAY, delay as number) as Duration;
      return { type: "denied", retry: { type, delay: wait } };
    }
  }
  throw new TypeError("The synchronization scope gave no valid decision.");
}

/** Reads the answer to a release, and throws if it has to be repeated. */
export function readRelease(answer: unknown): void {
  const { error, ok } = fieldsOf(answer);
  // A provider that closes gives back every claim itself.
  const isClosed =
    ok === false && fieldsOf(error)["type"] === "synchronization-closed";
  if (!isClosed) readResult(answer);
}

function readResult(answer: unknown): Fields {
  const result = fieldsOf(answer);
  if (result["ok"] === true) return result;
  throw result["ok"] === false
    ? result["error"]
    : new TypeError("The synchronization scope gave no valid result.");
}

const fieldsOf = (value: unknown): Fields =>
  typeof value === "object" && value !== null ? (value as Fields) : {};
