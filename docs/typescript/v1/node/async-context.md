# Request context in queued work

This page reports a problem found in the core while designing `@limitful/node`,
and recommends fixing it in the core. It proposes no API for the Node package.

## The problem

A service logs the request id with every line. Tracing libraries such as
OpenTelemetry attach a trace id the same way. Both keep the id in an
[`AsyncLocalStorage`](https://nodejs.org/api/async_context.html), so that no
function has to pass it on.

```ts
import { AsyncLocalStorage } from "node:async_hooks";
import { createRateController } from "limitful";

const request = new AsyncLocalStorage<{ requestId: string }>();

const log = (message: string) =>
  logger.info(message, { requestId: request.getStore()?.requestId });

const payments = createRateController({ concurrency: 1 });

const charge = payments.wrap(
  async ({ order }: { order: Order }, { signal }) => {
    log(`charging order ${order.id}`);
    return chargeOrder(order, signal);
  },
);

/** Runs once per HTTP request. */
function handleCheckout(requestId: string, order: Order) {
  return request.run({ requestId }, () => charge({ order }));
}
```

Two requests arrive together: request A with order 1 and request B with order 2.
You expect the second line to carry B. It carries A:

```text
expected                                what the core at 8da34d2 logs
{ requestId: "A" } charging order 1     { requestId: "A" } charging order 1
{ requestId: "B" } charging order 2     { requestId: "A" } charging order 2
```

Nothing fails. The log and the trace are wrong, which is worse: order 2 now
appears in the trace of a request that never touched it.

## What was measured

Measured with the built core of `8da34d2` on Node.js 24.4. Each row submits
work under different stores and records the store the work sees.

| Work | Store it sees | Right? |
| --- | --- | --- |
| A call that starts at once | Its caller's | Yes |
| A call that waited in a rate controller | That of the request whose task ended and freed the slot | **No** |
| A call that waited for time in a throughput controller | That of an earlier request | **No** |
| Later attempts of `withRetry` | Its caller's | Yes |
| Later attempts of a deferred retry job | That of the request that submitted it | Yes |
| The batch function of an accumulator | That of one of its callers | See [below](#what-no-fix-can-give) |
| An event listener | That of whatever caused the event | See [below](#what-no-fix-can-give) |

The cause: the store follows the chain of asynchronous steps. A queued task is
started by the code that frees a slot, and that code runs in the chain of
another request. Node's documentation describes the same trap for "resource
pools, such as database connection pools"
([async context](https://nodejs.org/api/async_context.html#using-asyncresource-for-a-worker-thread-pool)).

## Options

| Option | For | Against |
| --- | --- | --- |
| A. **The core starts every task from a promise step that was created when the call was made** | No option, no import, no Node code. Right by default. Works the same in Deno, Bun and any runtime that tracks async context. | A change in how the scheduler starts a task. Needs a test in the core that uses `node:async_hooks` (in the test only). |
| B. A new option in the core, `captureContext`, that a Node user sets to `AsyncLocalStorage.snapshot` | Explicit. Fits the coming `AsyncContext.Snapshot` of JavaScript. | The wrong context stays the default. Every Node user must know the option. A new override point, forever. |
| C. A wrapper in `@limitful/node`, `withAsyncContext(controller)` | No change to the core | It has to carry the context around the controller, in the input or in a table by job id. That breaks with `map` and with shared jobs. A controller someone forgot to wrap is wrong in silence. |
| D. The core imports `node:async_hooks` when it runs on Node | Right by default | Against the rule that the core has no Node built-ins and no checks for its runtime |
| E. Document it and change nothing | No work | Every Node service with tracing gets wrong traces |

**Recommendation: A.** It is how the two best-known libraries of this kind do
it, with no Node import:

- `p-limit` queues "the internal resolve function instead of the run function
  to preserve the asynchronous execution context"
  ([source](https://github.com/sindresorhus/p-limit/blob/main/index.js)).
- `p-queue` documents it: "The function runs in the async context of the
  `.add()` call (in Node.js 22.3 and later, Deno, and Bun)"
  ([readme](https://github.com/sindresorhus/p-queue#readme)).

Both options A and B were tried on Node.js 24.4 with a limiter of 15 lines. In
both, every task saw its caller's store.

With A, `@limitful/node` needs nothing for this, and this page shrinks to one
sentence in the controller guide: "a task runs in the async context of its
call". The sentence belongs to the core's test matrix, for every binding whose
language has such a context.

## Simple: correlate with the call's `id`

This works today and needs no context. Every call accepts an `id`. Events and
errors carry it as `jobId`.

<!-- dx: continues -->
```ts
payments.subscribe((event) => {
  if (event.type === "job-finished") {
    logger.info(`charge ${event.outcome}`, { requestId: event.jobId });
  }
});

function handleCheckoutWithId(requestId: string, order: Order) {
  return request.run({ requestId }, () => charge({ order }, { id: requestId }));
}
```

An `id` does not deduplicate calls, so two calls of one request may share it.

## Advanced: carry the context in the input, until the core is fixed

`AsyncLocalStorage.snapshot()` returns a function that runs another function in
the context of this moment. It is stable since Node.js 22.15. Take it when you
call, and use it inside the task:

<!-- dx: continues -->
```ts
type InContext = <Value>(run: () => Value) => Value;

const chargeInContext = payments.wrap(
  ({ order, inContext }: { order: Order; inContext: InContext }, { signal }) =>
    inContext(async () => {
      log(`charging order ${order.id}`);
      return chargeOrder(order, signal);
    }),
);

function handleCheckoutInContext(requestId: string, order: Order) {
  return request.run({ requestId }, () =>
    chargeInContext({ order, inContext: AsyncLocalStorage.snapshot() }),
  );
}
```

This was run against the core: three requests behind `concurrency: 1` each
logged their own id. It costs one extra field at every call site, which is why
it is a workaround and not the design.

## What no fix can give

- **A batch has many callers.** The batch function of an accumulator runs once
  for items of several requests. No single context is right for it. Put what
  the batch needs into each item: `{ row, requestId }`.
- **Events belong to the controller.** A listener runs in the context of
  whatever caused the event. Do not read the request's store in a listener. Use
  `jobId`, as in the simple example.
- **Shared jobs.** With `shareJobBy`, several callers get the result of one
  job. With option A, the job runs in the context of the caller that started
  it. The callers that joined later have no part in it.
