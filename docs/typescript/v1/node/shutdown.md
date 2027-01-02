# Signals and shutdown

The behavior on this page is decided in
[D-267](https://github.com/MatanelGordon/Limitful/blob/feat/typescript-v1/docs/decisions.md#d-267-a-drain-waits-for-running-work-and-the-application-handles-process-signals),
and the function that offers it, `closeOnSignals`, is built. It is on the
branch `ts/node` (commit `1bf644e`) and not merged yet. This page describes that
package from the developer's side: the problem, the code without it, and the
code with it. It changes nothing in the package. Three places where the design
could go further are [at the end](#where-the-design-could-go-further).

## The problem

A deploy stops your service. Kubernetes, Docker and systemd all do it the same
way: they send SIGTERM, wait, and then send SIGKILL.

A Node process with no handler ends the moment SIGTERM arrives. Every job in
the queue is gone, and every running job is cut off in the middle. Nothing is
announced, because nothing is left to announce it.

So you add a handler:

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 8 });

process.on("SIGTERM", async () => {
  await controller.close();
  process.exit(0);
});
```

This is better, and still wrong in five ways:

| # | What goes wrong | Why |
| --- | --- | --- |
| 1 | One stuck task holds the shutdown until SIGKILL | `close()` waits for running work, with no time limit. The kill then also hits work that could have been cancelled cleanly. |
| 2 | Ctrl+C still loses everything | SIGINT has no handler here, so Node ends at once. With the same handler for SIGINT, a second Ctrl+C would only wait again, and the only way out is to kill the process. |
| 3 | Forget `process.exit`, and a server never stops | "If one of these signals has a listener installed, its default behavior will be removed" ([Node.js](https://nodejs.org/api/process.html#signal-events)). The process then lives for as long as anything keeps it alive, such as a listening server. |
| 4 | With several resources, the order matters | An accumulator that sends its batches through a controller must close first. Closed together, its last batch is refused. |
| 5 | The parent sees a clean exit after Ctrl+C | A shell goes on with the next command of a script unless the process ended from the signal itself. Exit code 0 tells it that all is well. |

Written out for one controller and one server, with a time limit and a second
Ctrl+C, it looks like this:

```ts
import { createServer } from "node:http";
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 8 });
const server = createServer((request, response) => response.end("ok"));

let closing: Promise<void> | undefined;

function drain(signal: "SIGTERM" | "SIGINT") {
  closing ??= (async () => {
    await controller.close({ mode: "drain" });
    await new Promise((done) => server.close(done)); // the last answers go out
    process.removeAllListeners(signal);
    process.kill(process.pid, signal); // end the way the signal would have
  })();
}

function cancel() {
  void controller.close({ mode: "cancel-pending" });
  setTimeout(() => process.exit(1), 5_000).unref(); // work that ignores its signal
}

process.on("SIGTERM", () => {
  drain("SIGTERM");
  setTimeout(cancel, 20_000).unref(); // the grace period
});

process.on("SIGINT", () => {
  if (closing === undefined) drain("SIGINT");
  else cancel(); // the second Ctrl+C
});
```

Thirty lines that every service has to get right, and this version still does
not work on Windows. The controller guide on `feat/typescript-v1` has a shorter
form for one controller. The package is the same recipe, written and tested
once.

## Simple

```ts
import { createRateController, seconds } from "limitful";
import { closeOnSignals } from "@limitful/node";

const controller = createRateController({ concurrency: 8 });

closeOnSignals([controller], {
  gracePeriod: seconds(20),
  onError: (error) => logger.error("The shutdown had a problem.", error),
});
```

What it does:

| Signal | Who sends it | The first time | Again |
| --- | --- | --- | --- |
| SIGTERM | A deploy, `docker stop`, `kill` | `drain`. After `gracePeriod`, what is left is cancelled. | Nothing more |
| SIGINT | Ctrl+C | `drain`, for as long as the work takes | The second one cancels what is left |
| Any other, such as SIGABRT | | Not handled. Node does what it always does. | |

- `drain` refuses new calls, starts everything that is queued, and lets running
  work finish.
- Cancelling is `cancel-pending`: what is queued is cancelled, and the signal of
  what runs aborts.
- Then the process ends, also if a task ignores its signal or something fails
  to close. Its exit status is the one of the signal: 143 for SIGTERM and 130
  for SIGINT. Outside Windows it ends from the signal itself, so a shell and a
  service manager see a process that was stopped, not one that failed.

You must give two options. `gracePeriod` has no default, because only you know
how long your platform waits. `onError` has none, because the package logs
nothing for you and must not hide an error.

SIGTERM on a clock, with `gracePeriod: seconds(20)`:

| Time | What happens |
| --- | --- |
| 0 s | SIGTERM arrives. The resources start to drain, in order. |
| 20 s (`gracePeriod`) | What still waits is cancelled. The signals of running tasks abort. |
| At most 30 s (`forceExitAfter`, 10 seconds, later) | The process ends, whatever still runs |

If all work ends earlier, the process ends earlier.

## Advanced: a whole service

```ts
import { createServer } from "node:http";
import {
  createAsyncAccumulator,
  createRateController,
  milliseconds,
  seconds,
  type Result,
} from "limitful";
import { closeOnSignals, type ShutdownError } from "@limitful/node";

const mail = createRateController({ concurrency: 4 });

const emails = createAsyncAccumulator(
  async (rows: readonly Row[], { signal }): Promise<Result<void, never>[]> => {
    await Promise.all(rows.map((row) => sendEmail(row, signal)));
    return rows.map(() => ({ ok: true, value: undefined }));
  },
  {
    maxBatchSize: 50,
    accumulationInterval: milliseconds(200),
    controller: mail,
  },
);

const server = createServer((request, response) => response.end("ok"));

function report(error: ShutdownError) {
  switch (error.type) {
    case "close-failed":
    case "cleanup-failed":
      return logger.error(`Shutdown: ${error.type}`, { cause: error.cause });
    case "close-timed-out":
    case "cleanup-timed-out":
      return logger.error(`Shutdown: ${error.type}`);
  }
}

closeOnSignals([emails, mail], {
  gracePeriod: seconds(15),
  forceExitAfter: seconds(10),
  onError: report,
  cleanup: async () => {
    await new Promise((done) => server.close(done));
    await database.end();
  },
});
```

- **The list is the order.** `emails` closes first, so its last batch still
  goes through `mail`. Then `mail` drains. A synchronization provider comes
  last, and the package throws if one is listed before a controller.
- **`cleanup` is for everything that is not Limitful.** It runs once, when all
  work has ended, and the process waits for it.
- **Requests that arrive during the drain** find a controller that is closing.
  Their calls get `controller-closed`. Answer them with status 503, so that the
  client or the load balancer tries another instance. `server.close` in
  `cleanup` waits until the last answers are sent.

### Choosing the times

The platform decides how long you have. After SIGTERM the process ends within
`gracePeriod` plus `forceExitAfter`. Keep the sum below the platform's limit.

| Where | Signal | Time before SIGKILL | Fits |
| --- | --- | --- | --- |
| `docker stop` | SIGTERM | 10 seconds for Linux containers | `gracePeriod` 5 s, `forceExitAfter` 3 s |
| Kubernetes | SIGTERM | `terminationGracePeriodSeconds`, 30 seconds unless you change it | 15 s and 10 s |
| systemd | SIGTERM | `TimeoutStopSec`, 90 seconds unless configured | 60 s and 10 s |
| PM2 | **SIGINT** | 1.6 seconds | See below |

Two platforms need care:

- **PM2 sends SIGINT**, and kills "if your application does not exit by itself
  before 1.6s"
  ([PM2](https://pm2.keymetrics.io/docs/usage/signals-clean-restart/)). SIGINT
  drains with no time limit, so the kill arrives first. Set
  `PM2_KILL_SIGNAL=SIGTERM` and a longer `kill_timeout`.
- **Kubernetes keeps sending requests for a moment after SIGTERM**, until the
  pod is out of the load balancer. A `preStop` hook that sleeps a few seconds
  covers that. Its time is part of the 30 seconds: "this grace period applies to
  the total time it takes for both the `PreStop` hook to execute and for the
  Container to stop normally"
  ([Kubernetes](https://kubernetes.io/docs/concepts/containers/container-lifecycle-hooks/)).

### A controller with its own grace period

A controller may have its own
[`gracefulShutdownPeriod`](../controller.md). It keeps counting from the moment
that controller starts to close, after SIGINT too. And it has one effect that
is easy to miss:

> When the drain is cancelled, a controller **with** its own period does not
> abort its running tasks at once. It waits until its own period has ended.

Measured with the built core: a period of 600 ms, cancelled after 110 ms, and
the task was aborted after 658 ms.

So a controller with `gracefulShutdownPeriod: seconds(60)` and a `gracePeriod` of
20 seconds is never told to stop. The process ends at 30 seconds with that work
still running, and `onError` gets `close-timed-out`. Give controllers that you
pass to `closeOnSignals` no period of their own, or one that is shorter than
`gracePeriod`.

## You already have a shutdown library

Then you do not need `closeOnSignals`. Libraries such as
[close-with-grace](https://github.com/mcollina/close-with-grace) and
[terminus](https://github.com/godaddy/terminus), and the hooks of Fastify and
NestJS, already catch the signals and give you a place for your cleanup. Close
Limitful there, with the core alone. Give the drain a deadline, and cancel what
is left when it passes:

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 8 });

/** Call this from the hook of your shutdown library. */
async function closeLimitful(deadline: AbortSignal) {
  const drained = await controller.close({ mode: "drain", signal: deadline });
  if (!drained.ok) await controller.close({ mode: "cancel-pending" });
}

await closeLimitful(AbortSignal.timeout(8_000));
```

`close({ signal })` stops waiting when the signal aborts and resolves with
`close-cancelled`. The controller goes on closing. The second `close` turns the
drain into `cancel-pending`.

## Rules

- **Call it once, with everything.** A second call throws while the first is
  active. Two of them would race to end the process.
- **It returns a function that removes the handlers.** Once a signal has
  arrived, that function does nothing.
- **Your own listeners for the same signals still run.** One that calls
  `process.exit()` ends the process before the work is done.
- **Main thread only.** "Signals are not available on Worker threads"
  ([Node.js](https://nodejs.org/api/process.html#signal-events)).
- **Windows** delivers Ctrl+C, and the process then ends with status 130. It
  has no SIGTERM: "SIGTERM is not supported on Windows, it can be listened on".
  Whoever stops the process there ends it at once, and nothing can run.
- **Containers.** Start `node` directly. A shell or `npm` in between may not
  pass SIGTERM on to your process.
- **Not handled.** SIGKILL and SIGSTOP cannot be caught. SIGUSR1 belongs to the
  Node debugger. Uncaught exceptions are left to you: after one, the state of
  the process is unknown, and draining queues is not obviously right.

## Where the design could go further

These are proposals for the owner and the TypeScript lead. Each is an open
choice in [the overview](./README.md#open-choices), with options and a
recommendation.

| | Today | The gap |
| --- | --- | --- |
| [Stop the server first](./README.md#2-something-that-runs-before-the-drain) | `cleanup` runs after all work has ended | A request that is in flight when the signal arrives may still need the controller, and gets `controller-closed` |
| [Start it without a signal](./README.md#3-a-way-to-start-the-shutdown-without-a-signal) | Only SIGTERM and SIGINT start it | Windows services and PM2's message mode send a message, so nothing can run there |
| [Required options](./README.md#4-required-options) | `gracePeriod` and `onError` are required | The project's rule is that every option has a default |
