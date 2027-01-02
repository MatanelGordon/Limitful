import type { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import { RATE } from "../../src/internal/scripts/rate.js";
import type { Client } from "./real-redis.js";

const LEASE = "45000";

// The time travels in an extra key, so that Redis compiles the script once.
const source = RATE.source.replace(
  "redis.call('TIME')",
  () => "{ string.match(KEYS[4], '(%d+):(%d+)$') }",
);

/** Runs the real throughput script, with the server clock replaced by `clock`. */
export const scriptAt = (
  client: Client,
  clock: VirtualClock,
  prefix: string,
) => {
  const keys = ["", ":log", ":rules"].map((end) => `{${prefix}}:rate${end}`);
  return async (operation: string, ...rest: (string | number)[]) => {
    const now = clock.now();
    const time = `{${prefix}}:${Math.floor(now / 1_000)}:${(now % 1_000) * 1_000}`;
    return (await client.eval(source, {
      keys: [...keys, time],
      arguments: [operation, LEASE, ...rest.map(String)],
    })) as [number, number];
  };
};
