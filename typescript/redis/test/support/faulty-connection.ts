import type { VirtualClock } from "../../../main/test/support/virtual-clock.js";
import type {
  RedisAdapter,
  RedisOperation,
  RedisReply,
} from "../../src/adapter.js";
import type { FakeRedis } from "./fake-redis.js";

/** What happens to one command. */
export type Fault =
  /** Answers at once. */
  | "none"
  /** Fails, and Redis never sees it. */
  | "refuse"
  /** No answer, and Redis never sees it. */
  | "hang"
  /** Redis runs it, and the connection drops before the answer. */
  | "drop-after"
  /** Redis runs it, and no answer ever comes. */
  | "silent-after"
  /** Redis runs it late. The connection keeps the order of its commands. */
  | Readonly<{ slow: number }>;

/** One connection to a fake Redis, whose commands fail as a test says. */
export function faultyConnection(redis: FakeRedis, clock: VirtualClock) {
  const inner = redis.adapter();
  let last: Promise<unknown> = Promise.resolve();
  const connection = {
    fault: (() => "none") as (operation: RedisOperation) => Fault,
    calls: 0,
    execute(
      operation: RedisOperation,
      options: Readonly<{ signal: AbortSignal }>,
    ): Promise<RedisReply> {
      connection.calls++;
      const fault = connection.fault(operation);
      if (fault === "refuse") {
        return Promise.reject(new Error("connection refused"));
      }
      if (fault === "hang") return never();
      const delay = typeof fault === "object" ? fault.slow : 0;
      const due =
        delay === 0
          ? Promise.resolve()
          : new Promise<void>((resolve) => clock.setTimer(resolve, delay));
      // A command that was sent runs even if nobody waits for it any more.
      const run = Promise.all([last, due]).then(() =>
        inner.execute(operation, { signal: NEVER }),
      );
      last = run.catch(() => undefined);
      if (fault === "silent-after") return run.then(never);
      if (fault === "drop-after") {
        return run.then(() => {
          throw new Error("connection closed");
        });
      }
      options.signal.throwIfAborted();
      return run;
    },
  } satisfies RedisAdapter & Record<string, unknown>;
  return connection;
}

const never = (): Promise<never> => new Promise(() => undefined);

const NEVER = new AbortController().signal;
