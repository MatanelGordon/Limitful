# Node recipes: what needs no package

These are the Node topics that were considered for `@limitful/node` and left
out of it. Each one is a real problem. Each is solved by the core and a few
lines of Node, so a new API would only hide those lines.

Every section says why it is a recipe, and what would change that. The
examples type-check against the real `limitful` package. Those marked "run"
were also run against it on Node.js 24.4.

| Topic | Verdict |
| --- | --- |
| [HTTP server](#http-server-protect-an-expensive-route) | Recipe. Middleware for a framework is a package of its own. |
| [HTTP client](#http-client-a-fetch-that-obeys-the-limit) | Recipe. `fetch` is not a Node feature. |
| [Streams](#streams-a-million-rows-bounded-memory) | Recipe today. The real answer is in the core. |
| [Worker threads and cluster](#worker-threads-and-cluster) | Recipe. A shared limit without Redis is a candidate for later. |
| [Event-loop health](#event-loop-health) | Recipe. Eight lines with a probe. |

## HTTP server: protect an expensive route

### The problem

`GET /report` renders a PDF. Four at a time is what the machine can do. On a
busy morning 300 requests arrive. Without a limit they all start, all become
slow, and all time out together.

The usual answer today is a rate-limit middleware. It solves another problem.
[express-rate-limit](https://github.com/express-rate-limit/express-rate-limit)
is there "to limit repeated requests to public APIs": it counts the requests of
each client in a time window and answers 429. It does not know how much work
is running, and it has no queue.

### Simple (run)

Four reports run, twenty wait, and the rest are told to come back. A client
that gives up frees its place.

```ts
import { createServer } from "node:http";
import { createRateController } from "limitful";

const reports = createRateController({ concurrency: 4, maxQueued: 20 });

const buildReport = reports.wrap(({ id }: { id: string }, { signal }) =>
  renderReport(id, signal),
);

createServer(async (request, response) => {
  const url = new URL(request.url ?? "/", "http://localhost");
  const id = url.searchParams.get("id") ?? "";

  const clientLeft = new AbortController();
  response.on("close", () => {
    if (!response.writableFinished) clientLeft.abort();
  });

  const result = await buildReport({ id }, { signal: clientLeft.signal });

  if (result.ok) {
    response.end(result.value);
  } else if (result.error.type === "cancelled") {
    // The client left. Nobody is listening.
  } else if (result.error.type === "queue-full") {
    response.writeHead(503, { "retry-after": "5" }).end("Busy, try again.");
  } else {
    response.writeHead(500).end("The report failed.");
  }
}).listen(3000);
```

Listen for `close` on the **response**. On the request it also fires when the
body has been read, which is before the work is done.

### Advanced: deadlines, priorities and honest status codes

<!-- dx: continues -->
```ts
import { seconds, startWithin, type LimitfulError } from "limitful";

/** What a failed call means for the HTTP client. The mapping is yours. */
function toStatus(error: LimitfulError): number {
  switch (error.type) {
    case "queue-full":
    case "waiting-room-full":
    case "deadline-unreachable":
    case "controller-closed":
      return 503; // come back later
    case "timed-out":
      return error.stage === "execution" ? 504 : 503;
    case "cancelled":
      return error.reason === "shutdown" ? 503 : 499; // 499: the client left
    case "already-queued":
      return 409;
    case "invalid-call-options":
    case "task-threw":
      return 500;
  }
}

function retryAfterSeconds(): number {
  const estimate = reports.estimateStart();
  return estimate.type === "at" ? Math.ceil(estimate.startsIn / 1000) : 5;
}

async function report(id: string, plan: "free" | "paid", clientLeft: AbortSignal) {
  const result = await buildReport(
    { id },
    {
      signal: clientLeft,
      priority: plan === "paid" ? 2 : 0,
      // A report nobody will wait for is not worth starting.
      startDeadline: startWithin(seconds(10)),
    },
  );
  if (result.ok) return { status: 200, body: result.value };
  return {
    status: toStatus(result.error),
    headers: { "retry-after": String(retryAfterSeconds()) },
  };
}
```

- `startDeadline` rejects a call at once with `deadline-unreachable` when the
  controller can tell that it will not start in time. No work is wasted on it.
- `estimateStart()` is `unknown` for a limit on running work, because nobody
  knows when a task ends. Hence the fixed fallback.
- A limit per tenant is a
  [dynamic group controller](../dynamic-group-controller.md). The handler stays
  the same.

### Why this is not in the package

- The handler above is Node's own `http`. Express, Fastify, Hono, Koa and Next
  each have another shape for a handler, a request signal and an error
  response. One middleware cannot fit them. The project already decided that
  framework APIs "ship as separate adapter packages"
  ([D-161](../../../decisions.md#d-161-explicitly-out-of-scope)).
- Which status a failure becomes is a choice of the application: 503 or 429,
  with which body. A library that chose would be wrong half of the time.
- **It would change if** the same twenty lines appear in every service. Then
  `@limitful/express` and `@limitful/fastify` are the place, each in its
  framework's own style.

## HTTP client: a `fetch` that obeys the limit

### The problem

Your service calls a payment API that allows eight calls at a time. The calls
are made by the vendor's SDK, so you cannot wrap each one. Most SDKs accept
your own `fetch`.

### Simple (run)

A function with the signature of `fetch`, behind a controller:

```ts
import { createRateController } from "limitful";

const vendor = createRateController({ concurrency: 8 });

const limited = vendor.wrap(
  (
    { input, init }: { input: string | URL | Request; init?: RequestInit },
    { signal },
  ) => fetch(input, { ...init, signal }),
);

export const limitedFetch: typeof fetch = async (input, init) => {
  const own =
    init?.signal ?? (input instanceof Request ? input.signal : undefined);
  const result = await limited(
    init ? { input, init } : { input },
    own ? { signal: own } : {},
  );
  if (result.ok) return result.value;
  if (result.error.type === "task-threw") throw result.error.cause;
  if (own?.aborted) throw own.reason;
  return result.orThrow();
};
```

Give `limitedFetch` to the SDK. Every call it makes now waits its turn. The
caller's own signal removes a call from the queue, and stops one that runs.
The task's `signal` already follows the caller's, so the two need no joining.

An SDK looks at what `fetch` throws, so the wrapper throws what `fetch` would:

| What happened | `limitedFetch` rejects with | Run |
| --- | --- | --- |
| The network failed | The `TypeError` of `fetch` itself | Yes |
| The caller aborted, in the queue or while running | The signal's reason: `AbortError` or `TimeoutError` | Yes |
| The limit refused the call, for example `queue-full` | `LimitfulException`. This is the only new error. | Yes |

The slot is free again when the response headers arrive, as the promise of
`fetch` is settled then. Reading the body is outside the limit. To keep the
slot until the body is read, read it inside the task, as the next example does.

### Advanced: obey 429 and `Retry-After`

<!-- dx: continues -->
```ts
import { exponentialBackoff, milliseconds, seconds, withRetry } from "limitful";

class HttpError extends Error {
  constructor(
    readonly status: number,
    readonly retryAfterSeconds: number | undefined,
  ) {
    super(`HTTP ${status}`);
  }
}

const getJson = vendor.wrap(async ({ url }: { url: string }, { signal }) => {
  const response = await fetch(url, { signal });
  if (response.ok) return (await response.json()) as unknown;
  const retryAfter = Number(response.headers.get("retry-after"));
  throw new HttpError(
    response.status,
    Number.isFinite(retryAfter) && retryAfter > 0 ? retryAfter : undefined,
  );
});

const httpError = (failure: { type: string; cause?: unknown }) =>
  failure.type === "task-threw" && failure.cause instanceof HttpError
    ? failure.cause
    : undefined;

export const getJsonWithRetry = withRetry(getJson, {
  attempts: 5,
  classify: (failure) => {
    if (failure.type !== "task-threw") return { type: "caller-error" };
    const status = httpError(failure)?.status;
    if (status === undefined) return { type: "transient-failure" }; // network
    if (status === 429) return { type: "throttled" };
    return status >= 500 ? { type: "overloaded" } : { type: "caller-error" };
  },
  backoff: ({ attempt, error, random }) => {
    const told = httpError(error)?.retryAfterSeconds;
    return told !== undefined
      ? seconds(told)
      : exponentialBackoff({
          base: milliseconds(200),
          max: seconds(10),
          attempt,
          jitter: random,
        });
  },
});
```

The retry is outside the controller, so a call that waits for its next attempt
holds no slot.

### Why this is not in the package

- `fetch`, `AbortSignal.any` and `Response` exist in browsers, Deno and Bun
  too. A helper for them would belong to the core's guide, not to a Node
  package.
- For "at most N connections to one host", Node's HTTP client already has an
  option: in [undici](https://github.com/nodejs/undici/blob/main/docs/docs/api/Pool.md),
  `connections` is "the maximum number of `Client` instances the pool may
  create". Use it when that is all you need. Use a controller for a queue
  bound, priorities, a limit per second, or one limit over several hosts.
- **It would change if** users ask for an undici interceptor, so that code that
  cannot take a `fetch` is limited too. That is a package of its own.

## Streams: a million rows, bounded memory

### The problem

A file has a million rows. Each becomes one call to an API that allows 50 per
second. The two obvious loops are both wrong:

```ts
import { createThroughputController, seconds } from "limitful";

const api = createThroughputController({
  limit: 50,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const send = api.wrap((row: Row, { signal }) => sendEmail(row, signal));

async function oneByOne(rows: AsyncIterable<Row>) {
  for await (const row of rows) await send(row); // never two at a time
}

async function allAtOnce(rows: AsyncIterable<Row>) {
  const pending = [];
  for await (const row of rows) pending.push(send(row)); // reads the whole file
  await Promise.all(pending); // and the bounded queue refuses the rest
}
```

The first is slow when a call takes longer than 20 ms. The second reads
everything into memory, and the bounded queue rejects what does not fit. What
is missing is back-pressure: read the next row only when there is room.

The controlled function's own `map` waits for queue room, but it takes a list
or another synchronous iterable, and returns a list.

### Simple (run)

Node's streams have the missing piece. `readable.map` runs a bounded number of
calls and reads on only when one has ended. The controller keeps the limit.

<!-- dx: continues -->
```ts
import { Readable } from "node:stream";

async function sendAll(rows: AsyncIterable<Row>) {
  let sent = 0;
  await Readable.from(rows)
    .map((row: Row) => send(row).orThrow(), { concurrency: 16 })
    .forEach(() => {
      sent += 1;
    });
  return sent;
}
```

At most 16 calls are pending at a time: in a run with 200 rows and a limit of
50 per 100 ms, never more. The stream reads some rows ahead of the calls, so
count on a few dozen rows in memory, not on exactly 16.

`concurrency` is a second limit. Sixteen calls of 400 ms each are 40 per second,
below the 50 the API allows. Raise it when calls are slow.

`readable.map` is marked experimental in
[Node's documentation](https://nodejs.org/api/stream.html#readablemapfn-options).
Outside Node, or to avoid it,
[`pMapIterable`](https://github.com/sindresorhus/p-map#pmapiterableinput-mapper-options)
does the same for any async iterable.

### Advanced: keep going after failures, and stop on a signal

<!-- dx: continues -->
```ts
async function sendAllAndReport(rows: AsyncIterable<Row>, stop: AbortSignal) {
  const failed: Row[] = [];
  const results = Readable.from(rows).map(
    async (row: Row) => ({ row, result: await send(row, { signal: stop }) }),
    { concurrency: 16, signal: stop },
  );
  for await (const { row, result } of results) {
    if (!result.ok && result.error.type !== "cancelled") failed.push(row);
  }
  return failed;
}
```

A call resolves with a result, so one bad row does not destroy the stream.

### Why this is not in the package

- The missing piece is not a Node feature. An `AsyncIterable` is also a
  database cursor, a web `ReadableStream` and a paginated API in a browser.
- **The better fix is in the core:** let `map` accept an `AsyncIterable` and
  return one, reading on only when there is queue room. Which inputs `map`
  accepts is an open item of
  [D-259](../../../decisions.md#d-259-typescript-wrapped-functions-offer-map).
  This is [a question for the owner](./README.md#questions-for-the-owner).
- A Node `Transform` stream would add nothing on top of that: `Readable.from`
  and `pipeline` already accept async iterables.

## Worker threads and cluster

Three separate problems hide here.

### CPU work blocks the event loop

A controller limits how many promises are unsettled. It does not create
threads. Eight CPU-heavy tasks behind `concurrency: 8` still run one after
another, and block everything else. Use a worker pool such as
[Piscina](https://github.com/piscinajs/piscina) for the CPU work.

**Simple.** A controller in front of the pool is still useful: it adds
priorities, a start deadline and one shared queue bound.

```ts
import { createRateController, seconds, startWithin } from "limitful";

const cpu = createRateController({ concurrency: 4, maxQueued: 100 });

const resize = cpu.wrap((image: { path: string }, { signal }) =>
  pool.run(image, { signal }),
);

const thumbnail = await resize(
  { path: "a.png" },
  { priority: 2, startDeadline: startWithin(seconds(5)) },
);
```

### Every process has its own limit

A controller lives in one process. Eight cluster workers with `concurrency: 8`
make 64 calls at a time. The same is true for worker threads, for PM2's cluster
mode and for eight containers.

| Option | For | Against |
| --- | --- | --- |
| Divide by hand | No dependency | Wrong as soon as the number of workers changes. Idle workers waste their share. |
| [`@limitful/redis`](../redis-synchronization.md) | Exact or loose, and it also works across machines | Needs Redis |
| A provider that coordinates over the cluster's own messages | No Redis on one machine | Not designed. A real piece of work: the primary process becomes the bookkeeper. |

**Advanced: divide by hand.**

```ts
import cluster from "node:cluster";
import { availableParallelism } from "node:os";
import { createRateController } from "limitful";

const TOTAL = 64;
const workers = availableParallelism();

if (cluster.isPrimary) {
  for (let index = 0; index < workers; index++) cluster.fork();
} else {
  const share = Math.max(1, Math.floor(TOTAL / workers));
  const controller = createRateController({ concurrency: share });
}
```

A provider over cluster messages has prior art:
[rate-limiter-flexible](https://github.com/animir/node-rate-limiter-flexible)
"works in Cluster or PM2 without additional software". It is left out of v1
and listed as [a question for the owner](./README.md#questions-for-the-owner).

### Signals reach only some of them

- **In a worker thread, signals never arrive.** Close the controllers of a
  thread when the main thread tells it to, with a message.
- **Ctrl+C in a terminal** reaches the primary and all cluster workers, because
  they share the terminal.
- **SIGTERM depends on who sends it.** `kill`, Docker and Kubernetes signal one
  process, the primary. systemd signals every process of the service: with its
  default `KillMode`, "all remaining processes in the control group of this
  unit will be killed on unit stop"
  ([systemd](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html)).
- **A worker dies with its primary.** When the primary is gone, Node ends each
  worker at once, in the middle of its drain.

So the primary has two jobs: pass SIGTERM on, and stay alive until the last
worker has ended.

```ts
import cluster from "node:cluster";
import { createRateController, seconds } from "limitful";
import { closeOnSignals } from "@limitful/node";

if (cluster.isPrimary) {
  for (let index = 0; index < 4; index++) cluster.fork();
  let stopping = false;

  process.on("SIGINT", () => {
    stopping = true; // the terminal already told every worker
  });
  process.on("SIGTERM", () => {
    stopping = true;
    for (const worker of Object.values(cluster.workers ?? {})) {
      worker?.kill("SIGTERM");
    }
  });
  cluster.on("exit", () => {
    const left = Object.keys(cluster.workers ?? {}).length;
    if (stopping && left === 0) process.exit(0);
  });
} else {
  const controller = createRateController({ concurrency: 8 });
  closeOnSignals([controller], {
    gracePeriod: seconds(20),
    onError: (error) => logger.error("The shutdown had a problem.", error),
  });
}
```

A worker under systemd gets SIGTERM twice, from systemd and from the primary.
That is harmless: `closeOnSignals` does nothing more on a repeated SIGTERM.

This example was not run. It needs SIGTERM, which Windows does not have.

## Event-loop health

### The problem

Each job downloads a document, parses it and stores the result. The parsing
is a short piece of CPU work. At `concurrency: 32`, thirty-two of those pieces
stand in line on the one thread, and everything else waits behind them. Timers
fire late, health checks time out, and the orchestrator restarts a service that
was only working too hard. The limit should fall when the loop is saturated.

This helps for work that mixes waiting and computing. Work that only computes
runs one job at a time whatever the limit says, and needs
[a worker pool](#cpu-work-blocks-the-event-loop).

### Simple (run): measure it with a probe

Node reports how busy the loop was as a number from 0 to 1. A
[probe](../probe.md) reads it every second and remembers the last value.

```ts
import { performance } from "node:perf_hooks";
import { createProbe, seconds } from "limitful";

let previous = performance.eventLoopUtilization();

export const loopPressure = createProbe(
  () => {
    const now = performance.eventLoopUtilization();
    const { utilization } = performance.eventLoopUtilization(now, previous);
    previous = now;
    return utilization;
  },
  { every: seconds(1) },
);

/** For a handler: refuse new work while the loop is saturated. */
export function isSaturated(): boolean {
  const current = loopPressure.current();
  return current.type === "value" && current.isFresh && current.value > 0.9;
}
```

### Advanced: let it lower the limit

An [adaptive policy](../adaptive-capacity-policy.md) accepts such a reading as
its safety signal. The controller then runs 8 at a time, goes up to 32 while
work is waiting, and returns to 8 when the loop is under pressure.

<!-- dx: continues -->
```ts
import { createDefaultOverclockPolicy, createRateController } from "limitful";

const documents = createRateController({
  concurrency: 32,
  adaptive: createDefaultOverclockPolicy({
    nominal: 8,
    safety: () => loopPressure.current(),
  }),
});
```

### Why this is not in the package

- It is eight lines, and the core already has both halves: the probe and the
  safety signal. A function `eventLoopPressure()` would save six of them.
- The thresholds are the application's. A helper would have to guess them, or
  take so many options that it is no shorter than the recipe.
- For "answer 503 when the process is overloaded" in Fastify,
  [@fastify/under-pressure](https://github.com/fastify/under-pressure) already
  exists, with limits for event-loop delay, utilization and memory.
- **It would change if** the owner wants the Node package to be more than
  signals. Then this is the first candidate, because it is small and needs
  `node:perf_hooks`.
