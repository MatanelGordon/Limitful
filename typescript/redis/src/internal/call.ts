import type { Clock, Duration } from "limitful";
import type { RedisAdapter, RedisOperation, RedisReply } from "../adapter.js";

export type Connection = Readonly<{
  adapter: RedisAdapter;
  clock: Clock;
  timeout: Duration;
}>;

/** Runs one script, and rejects if Redis does not answer in time. */
export function callRedis(
  { adapter, clock, timeout }: Connection,
  operation: RedisOperation,
): Promise<RedisReply> {
  const controller = new AbortController();
  return new Promise<RedisReply>((resolve, reject) => {
    const expire = () => {
      const error = new Error(
        `Redis did not answer the ${operation.script.name} script within ${timeout} ms.`,
      );
      reject(error);
      controller.abort(error);
    };
    const cancel = setDeadline(clock, timeout, expire);
    const settle = <T>(finish: (value: T) => void) => {
      return (value: T) => {
        cancel();
        finish(value);
      };
    };
    runAdapter(adapter, operation, controller.signal).then(
      settle(resolve),
      settle(reject),
    );
  });
}

/** An adapter is user code, so it may also throw instead of rejecting. */
async function runAdapter(
  adapter: RedisAdapter,
  operation: RedisOperation,
  signal: AbortSignal,
): Promise<RedisReply> {
  return await adapter.execute(operation, { signal });
}

/** Calls `onLate` after `delay`. Returns a function that prevents it. */
export function setDeadline(
  clock: Clock,
  delay: number,
  onLate: () => void,
): () => void {
  // After the event loop was blocked, timers run before replies that already
  // arrived. One more turn lets such a reply win.
  let timer = clock.setTimer(() => {
    timer = clock.setTimer(onLate, 0);
  }, delay);
  return () => timer.cancel();
}
