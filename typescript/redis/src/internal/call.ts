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
    // After the event loop was blocked, timers run before replies that already
    // arrived. One more turn lets such a reply win.
    let timer = clock.setTimer(() => {
      timer = clock.setTimer(expire, 0);
    }, timeout);
    const settle = <T>(finish: (value: T) => void) => {
      return (value: T) => {
        timer.cancel();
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
