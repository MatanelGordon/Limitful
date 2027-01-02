# `@limitful/node`

These pages describe the problems a Node developer has with queues and limits,
and the smallest package that solves them. They do not record decisions. Every
open choice is listed [below](#open-choices) with a recommendation, for the
owner to decide.

**What exists.** The package is decided in
[D-267](https://github.com/MatanelGordon/Limitful/blob/feat/typescript-v1/docs/decisions.md#d-267-a-drain-waits-for-running-work-and-the-application-handles-process-signals)
and built by the TypeScript lead: one function, `closeOnSignals`, on the branch
`ts/node` (commit `1bf644e`, not merged yet). These pages follow that package
and change nothing in it. Its source was read for these pages. Its tests were
not run.

**What these pages add.** The developer's view of that function, a fault found
in the core, and a verdict on every other Node topic. The core they build on is
`origin/feat/typescript-v1` (commit `8da34d2`), and the examples are
type-checked against it.

## The short version

1. **The package is one function, and that is the right size.**
   `closeOnSignals` closes your controllers in order when the process is told
   to stop, and then ends the process: [signals and shutdown](./shutdown.md).
2. **One Node problem is a fault in the core.** Work that waited in a queue runs
   in the `AsyncLocalStorage` context of another request. Logs and traces get
   the wrong id. It should be fixed in the core, with no new API:
   [request context in queued work](./async-context.md).
3. **Everything else is a recipe.** HTTP servers and clients, streams, worker
   threads, cluster and event-loop health were all considered. Each is solved
   by the core and a few lines of Node: [recipes](./recipes.md).
4. **A separate package is right**, as D-267 says:
   [one package or three?](../react/packaging.md)

## Questions for the owner

In order of how much depends on the answer.

1. **Core: async context.** May the TypeScript lead be asked to make a queued
   task run in the async context of its call? It is a fault today, with a
   measurement and a known fix. [Choice 6](#6-request-context)
2. **Stopping the server first.** Should `closeOnSignals` get a place for work
   that runs before the drain, so that requests in flight can finish?
   [Choice 2](#2-something-that-runs-before-the-drain)
3. **Starting without a signal.** Should a shutdown also be startable by hand,
   for Windows services and PM2's message mode? It changes what the function
   returns, so it is cheaper before the first release.
   [Choice 3](#3-a-way-to-start-the-shutdown-without-a-signal)
4. **Required options.** `gracePeriod` and `onError` have no default. The
   project's rule says every option has one. Keep them required (recommended)?
   [Choice 4](#4-required-options)
5. **Core: `map` over an `AsyncIterable`.** Should D-259's open item on input
   types be settled so that streams need no recipe?
   [Choice 7](#7-streams)
6. **Cluster.** Is a limit shared by the workers of one machine, without Redis,
   worth designing after v1? [Choice 8](#8-a-limit-shared-by-cluster-workers)
7. **Size.** Is "one function and recipes" the package you want, or should
   event-loop health be in it as well?

The packaging question is asked once, in
[the React overview](../react/README.md#questions-for-the-owner).

## Read in this order

| Page | What it answers |
| --- | --- |
| [shutdown.md](./shutdown.md) | What happens on SIGTERM and SIGINT, the code you write today, `closeOnSignals`, choosing the times |
| [async-context.md](./async-context.md) | The wrong request id in queued work: the measurement, five options, a workaround |
| [recipes.md](./recipes.md) | HTTP server, HTTP client, streams, workers and cluster, event-loop health: the code, and why each is not an API |

## Problems, and what solves each

| The developer's problem | What goes wrong today | Solved by |
| --- | --- | --- |
| A deploy kills queued and running jobs | Node ends at once on SIGTERM. A hand-written handler has five traps. | [`closeOnSignals`](./shutdown.md) |
| A log line carries another request's id | A queued task runs in the context of whatever freed its slot | [A fix in the core](./async-context.md#options) |
| An expensive route takes the server down | Rate-limit middleware counts requests per client. It does not limit running work. | The core. [Recipe](./recipes.md#http-server-protect-an-expensive-route) |
| A vendor's SDK ignores the vendor's own limit | You cannot wrap calls you do not make | The core, as a `fetch`. [Recipe](./recipes.md#http-client-a-fetch-that-obeys-the-limit) |
| A million rows, one limited API | A loop is too slow, or reads everything into memory | The core with `readable.map`. [Recipe](./recipes.md#streams-a-million-rows-bounded-memory) |
| Eight cluster workers make 64 calls, not 8 | A limit lives in one process | [`@limitful/redis`](../redis-synchronization.md), or divide by hand. [Recipe](./recipes.md#every-process-has-its-own-limit) |
| The event loop is saturated and health checks fail | Nothing connects the loop to the limit | The core's probe and adaptive policy. [Recipe](./recipes.md#event-loop-health) |

## What was cut, and why

The brief named the Node areas below. One became the package. This is what
happened to the others.

| Area | Verdict | Reason | It would come back if |
| --- | --- | --- | --- |
| Signals and graceful shutdown | **In the package** | Decided in D-267. Hand-written code gets it wrong in five ways. | |
| `AsyncLocalStorage` | **A fix in the core** | The right behavior needs no Node code. A wrapper in this package could be forgotten in silence. | The core cannot be changed. Then a `captureContext` option is next best. |
| HTTP server middleware | Recipe | Every framework has another handler shape. Framework APIs ship as their own packages ([D-161](../../../decisions.md#d-161-explicitly-out-of-scope)). | Users ask for `@limitful/express` or `@limitful/fastify` |
| HTTP client middleware | Recipe | `fetch` is not specific to Node. undici already limits connections per host. | Users need an undici interceptor |
| Streams | Recipe | The gap is `map` over an `AsyncIterable`, which belongs to the core | Never here |
| `worker_threads` | Recipe | CPU work needs a worker pool, which exists. Signals never reach a thread. | |
| Cluster | Recipe, and a candidate | A limit shared between the workers of one machine, without Redis, is a real wish. It is a synchronization provider, and a large piece of work. | The owner wants it |
| Event-loop health | Recipe | Eight lines with a probe and the adaptive policy's safety signal | The package should be more than signals. Then it is the first candidate. |

## Open choices

Choices 2 to 5 are about `closeOnSignals` as it is built. They are proposals to
the TypeScript lead, not corrections.

### 1. Separate package or subpath export

Argued on [the packaging page](../react/packaging.md).
**Recommendation: a separate package**, as it is built.

### 2. Something that runs before the drain

Today `cleanup` runs after all work has ended. The package's own guide says
what that means for a server: requests that arrive during the drain get
`controller-closed`, and the server answers 503.

That is also true for a request that was already in flight when the signal
arrived and reaches the controller a moment later. The usual order in a service
is the other way round: stop accepting, let the requests in flight finish with
everything still open, then drain what is left.

| Option | For | Against |
| --- | --- | --- |
| A. As built: `cleanup` after the work | One hook. A load balancer retries the 503s. | Requests in flight fail. A failed POST is not retried by anybody. |
| B. A second optional hook that runs first and is awaited, for example `before: () => stopAccepting()` | The usual order. No default changes. | It counts against `gracePeriod`, so a slow request shortens the drain. One more option. |
| C. Functions allowed in the list of resources | One list shows the whole order | The list is checked today: every entry is a Limitful resource, and providers come last. Functions would weaken that. |

**Recommendation: B.** In Kubernetes a `preStop` hook lowers the need, because
traffic stops before SIGTERM. Elsewhere there is no such hook.

### 3. A way to start the shutdown without a signal

`closeOnSignals` returns a function that removes the handlers. Only a signal
starts the shutdown.

| Option | For | Against |
| --- | --- | --- |
| A. As built | Smallest surface. Nothing to misuse. | On Windows no SIGTERM ever arrives, so a stop there runs nothing. PM2's message mode and Windows services send a message instead. A test needs a child process. |
| B. Return an object: `{ shutdown(), remove() }` | The application can start the same shutdown from a message, or from its own rule for a fatal error | More surface. It changes the return type, which is a breaking change once released. |

**Recommendation: B, decided before the first release.** After it, A can only
become B by breaking callers.

### 4. Required options

`gracePeriod` and `onError` must be given. The project's rule is that every
optional behavior has a default.

| Option | For | Against |
| --- | --- | --- |
| A. As built: both required | `gracePeriod` is the number that defines the shutdown, as `concurrency` defines a controller, and [D-248](../../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) gives the core's period no default either. A required `onError` keeps two rules at once: nothing is logged for you, and no error is swallowed. | The first use is four lines, not one |
| B. Defaults: 5 seconds, and errors to stderr | One line | A default period is wrong for most platforms: too short for Kubernetes, too long for PM2. Writing to stderr is logging for the user. |

**Recommendation: A.** They are required inputs, not optional ones without a
default. The owner should confirm that reading of the rule.

### 5. A controller's own period after the drain is cancelled

A controller with its own `gracefulShutdownPeriod` does not abort its running
work when the drain is cancelled. It waits for its own period
([measured](./shutdown.md#a-controller-with-its-own-grace-period)). With a
period longer than `gracePeriod`, the process ends with work that was never
told to stop. This follows from D-267 and is not a bug.

| Option | For | Against |
| --- | --- | --- |
| A. Document it, as the shutdown page now does | No change | Easy to get wrong, and it shows only as `close-timed-out` during a deploy |
| B. The package warns when a resource has a period longer than `gracePeriod` | Caught at start | A controller does not show its period in `snapshot()`, so the core would have to |

**Recommendation: A now, and B if the core ever shows the period.**

### 6. Request context

Five options, on [their own page](./async-context.md#options).
**Recommendation: fix it in the core**, and add nothing to this package.

### 7. Streams

A controlled function's `map` takes a list and returns a list. A stream needs
an `AsyncIterable` in and out, read only when there is queue room.
[The recipe](./recipes.md#streams-a-million-rows-bounded-memory) covers it with
Node's experimental `readable.map`.

**Recommendation: settle it in the core**, under the open item of
[D-259](../../../decisions.md#d-259-typescript-wrapped-functions-offer-map). It
is not a Node feature.

### 8. A limit shared by cluster workers

The three options are in
[the recipe](./recipes.md#every-process-has-its-own-limit).
**Recommendation: not in v1.** Redis covers it, and dividing by hand covers the
simple case.

## What is assumed and what was tried

Run on Node.js 24.4 on Windows with the built core of `8da34d2`:

| Claim | Result |
| --- | --- |
| A queued task sees another request's `AsyncLocalStorage` store | Confirmed for a rate controller and a throughput controller |
| Retries keep their caller's store | Confirmed for `withRetry` and the deferred retry queue |
| Starting a task from a promise step made at the call keeps the store | Confirmed with a 15-line limiter, not with the core |
| The workaround with `AsyncLocalStorage.snapshot()` in the input | Confirmed with the core |
| A controller with its own period is not aborted when the drain is cancelled | Confirmed: period 600 ms, cancelled at 110 ms, aborted at 658 ms |
| The HTTP server recipe answers 503 when full, and a request whose client left never starts | Confirmed |
| `limitedFetch` rejects as `fetch` would | Confirmed: a success, an abort in the queue and while running, a network error, and `LimitfulException` for a full queue |
| `readable.map` with a controller keeps at most 16 calls pending | Confirmed: 200 rows, limit 50 per 100 ms |
| The event-loop probe gives a fresh number from 0 to 1 | Confirmed. That the policy lowers the limit under pressure was not tried. |

Not run, and therefore taken from source or documentation:

- `closeOnSignals` itself. Its behavior on these pages comes from its source
  and its README at `1bf644e`.
- Everything about signals on Linux, in containers and under process managers.

## Prior art

| Source | What it shows |
| --- | --- |
| [Node.js: signal events](https://nodejs.org/api/process.html#signal-events) | A listener removes the default exit. SIGTERM is not supported on Windows. Signals do not reach worker threads. |
| [Kubernetes: pod termination](https://kubernetes.io/docs/concepts/workloads/pods/pod-lifecycle/#pod-termination) | TERM first, and "once the grace period has expired, the KILL signal is sent" |
| [Kubernetes: lifecycle hooks](https://kubernetes.io/docs/concepts/containers/container-lifecycle-hooks/) | `preStop` runs before TERM and counts against the grace period |
| [`docker stop`](https://docs.docker.com/reference/cli/docker/container/stop/) | SIGTERM, then SIGKILL after 10 seconds for Linux containers |
| [systemd.kill](https://www.freedesktop.org/software/systemd/man/latest/systemd.kill.html) | By default every process of a unit gets SIGTERM, not only the main one |
| [PM2: graceful stop](https://pm2.keymetrics.io/docs/usage/signals-clean-restart/) | SIGINT, then SIGKILL after 1.6 seconds. A message instead of a signal where signals do not exist. |
| [close-with-grace](https://github.com/mcollina/close-with-grace) | One call for a graceful exit. 10 seconds by default. A second signal ends the process at once. |
| [terminus](https://github.com/godaddy/terminus) | Shutdown for HTTP servers, with a hook that runs before it starts, so that Kubernetes can stop sending traffic first |
| [http-terminator](https://github.com/gajus/http-terminator) | Why `server.close()` alone was not enough for open connections |
| [Node.js: async context](https://nodejs.org/api/async_context.html) | `AsyncLocalStorage.snapshot()`, stable since 22.15. The warning about resource pools. |
| [p-limit](https://github.com/sindresorhus/p-limit/blob/main/index.js), [p-queue](https://github.com/sindresorhus/p-queue#readme) | Both keep the caller's async context, with no Node import |
| [AsyncContext proposal](https://github.com/tc39/proposal-async-context) | Stage 2. `AsyncContext.Snapshot` would give browsers the same thing. |
| [express-rate-limit](https://github.com/express-rate-limit/express-rate-limit) | Counts requests per client and answers 429. A different problem from limiting running work. |
| [@fastify/under-pressure](https://github.com/fastify/under-pressure) | "Service Unavailable" from event-loop delay, utilization and memory |
| [undici: Pool](https://github.com/nodejs/undici/blob/main/docs/docs/api/Pool.md), [RetryAgent](https://github.com/nodejs/undici/blob/main/docs/docs/api/RetryAgent.md) | Connection limits per host and retries, inside Node's HTTP client |
| [Node.js: `readable.map`](https://nodejs.org/api/stream.html#readablemapfn-options) | Bounded concurrency with back-pressure. Experimental. |
| [p-map](https://github.com/sindresorhus/p-map) | `pMapIterable`, the same for any async iterable |
| [Piscina](https://github.com/piscinajs/piscina) | A worker pool with a queue bound and `AbortSignal` |
| [rate-limiter-flexible](https://github.com/animir/node-rate-limiter-flexible) | Limits shared in a cluster "without additional software" |

## How the examples were checked

Every `ts` block of these pages is compiled by the same script as the React
pages:

```sh
docs/typescript/v1/react/_check/check.sh
```

It builds the core of `origin/feat/typescript-v1` and compiles every block with
TypeScript 7.0.2 in strict mode, against the real `limitful` package and the
types of Node.js 24. `@limitful/node` is not on that branch yet, so its public
types are copied from `ts/node` into
[limitful-node.d.ts](./_check/limitful-node.d.ts). Names of your application,
such as `renderReport` and `logger`, are declared in
[app.d.ts](./_check/app.d.ts).
