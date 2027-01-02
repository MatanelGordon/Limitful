# @limitful/node

Close [Limitful](https://github.com/MatanelGordon/Limitful) controllers when Node
gets a signal to stop, and then end the process.

```sh
npm install limitful @limitful/node
```

<!-- smoke -->

```ts
import { closeOnSignals } from "@limitful/node";
import { createRateController, seconds } from "limitful";

const controller = createRateController({ concurrency: 8 });

closeOnSignals([controller], {
  gracePeriod: seconds(20),
  onError: (error) => console.error(error),
});
```

| Signal                      | What happens                                                     |
| --------------------------- | ---------------------------------------------------------------- |
| SIGTERM, a deploy or a stop | Work finishes. After `gracePeriod`, what is left is cancelled    |
| SIGINT, Ctrl+C              | Work finishes, however long it takes. A second Ctrl+C cancels it |
| Any other, such as SIGABRT  | Nothing. Node does what it always does                           |

The process ends after that, also if a task ignores its abort signal or something
fails to close. Its exit status is the usual one for the signal: 143 for SIGTERM
and 130 for SIGINT.

## With a server and a database

Close your own things in `cleanup`. It runs when all work has ended, and the
process waits for it.

```ts
closeOnSignals([emails, controller, redisLimits], {
  gracePeriod: seconds(15),
  onError: (error) => log.error(error),
  cleanup: async () => {
    await new Promise((resolve) => server.close(resolve));
    await pool.end();
    await redis.close();
  },
});
```

- **Call it once, with everything.** The process ends after one call is done, so
  a second call throws.
- **List first what uses the others.** They close one after the other, in your
  order: an accumulator or retry queue, then its controller, then the
  synchronization provider. A provider before a controller throws. So each can
  finish its work through the next.
- **While a controller closes, it refuses new calls** with `controller-closed`. A
  server can answer those requests with status 503. `server.close` in `cleanup`
  waits until the last answers are sent.

## Options

| Option           | Default  | Meaning                                                                             |
| ---------------- | -------- | ----------------------------------------------------------------------------------- |
| `gracePeriod`    | required | How long SIGTERM lets work finish                                                   |
| `onError`        | required | Receives each error of the shutdown: see `ShutdownError`                            |
| `cleanup`        | none     | Your own cleaning up, awaited before the process ends                               |
| `forceExitAfter` | 10 s     | The longest time from the end of the drain, or from cancelling, to the process exit |
| `clock`          | system   | The time source, for tests                                                          |

After SIGTERM the process ends within `gracePeriod` + `forceExitAfter`. Keep the
sum below what your platform allows before it kills the process: 30 seconds in
Kubernetes, 10 in Docker. Cancelled work gets at most half of `forceExitAfter`,
so that `cleanup` has time left.

A controller with its own `gracefulShutdownPeriod` also cancels running work when
that ends, after SIGINT too.

## Good to know

- `closeOnSignals` returns a function that removes the handlers. Once a signal
  has arrived, it does nothing.
- Your own listeners for the same signals still run. One that calls
  `process.exit()` ends the process before the work is done.
- Call it in the main thread. Node gives no signals to worker threads.
- **Windows** delivers Ctrl+C, and the process then ends with status 130. It has
  no SIGTERM: whoever stops the process ends it at once, and nothing can run.
