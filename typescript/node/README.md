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

// Fits the 30 seconds that Kubernetes gives a process to stop.
closeOnSignals([controller], {
  gracePeriod: seconds(15),
  onError: (error) => console.error(error),
});
```

| Signal                      | What happens                                                  |
| --------------------------- | ------------------------------------------------------------- |
| SIGTERM, a deploy or a stop | Work finishes. After `gracePeriod`, what is left is cancelled |
| SIGINT, Ctrl+C              | Work finishes, however long it takes                          |
| A second Ctrl+C             | Work is cancelled                                             |
| A third Ctrl+C              | The process ends at once, without `cleanup`                   |
| Any other, such as SIGABRT  | Nothing. Node does what it always does                        |

When the work has finished or is cancelled, `cleanup` runs and the process ends,
also if a task ignores its abort signal or something fails to close. Its exit
status is the usual one for the signal: 143 for SIGTERM and 130 for SIGINT.

From then on, one Ctrl+C is enough to end the process at once. Presses within half
a second count as one, because `npm` can pass the same Ctrl+C on twice.

## With a server and a database

Close your own things in `cleanup`. It runs when all work has ended, and the
process waits for it.

```ts
// The accumulator `emails` uses `emailLimit`. Nothing uses `paymentLimit`.
closeOnSignals([[emails, paymentLimit], emailLimit, redisLimits, redisHealth], {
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
- **Order the list by need.** An accumulator needs its controller to finish its
  work, a controller needs its synchronization provider, and a provider needs the
  healthcheck. List each thing before everything it needs, and as early as that
  allows. They close one after the other:
  1. What nothing else needs: accumulators, retry queues, and controllers that you
     only call yourself
  2. The controllers that the accumulators and retry queues need
  3. Synchronization providers
  4. The Redis healthcheck, always last
- **Put what does not need each other in an inner list**, as above. They close at
  the same time. In a plain list, the second one takes new calls until the first
  one has closed, and has less time left to finish its own.
- **Not every mistake in the order is noticed.** A provider before something that
  uses it throws, and so does one in the same inner list. But if a controller comes
  before its accumulator, or shares an inner list with it, the last batches fail
  with `controller-closed`. And if a healthcheck closes before the work is done,
  all processes together can exceed the shared limit for a while.
- **While a controller closes, it refuses new calls** with `controller-closed`. A
  server can answer those requests with status 503. `server.close` in `cleanup`
  waits until the last answers are sent.

## Options

| Option           | Default  | Meaning                                                  |
| ---------------- | -------- | -------------------------------------------------------- |
| `gracePeriod`    | required | How long SIGTERM lets work finish                        |
| `onError`        | required | Receives each error of the shutdown: see `ShutdownError` |
| `cleanup`        | none     | Your own cleaning up, awaited before the process ends    |
| `forceExitAfter` | 10 s     | The longest time for everything after the drain          |
| `clock`          | system   | The time source, for tests                               |

`forceExitAfter` does not count from the signal. It counts from the moment all
work has finished or is cancelled. Cancelled work gets at most half of it, so that
`cleanup` has time left.

After SIGTERM the process ends within `gracePeriod` + `forceExitAfter`. Keep the
sum below the time your platform gives a process to stop:

| Platform   | Gives | `gracePeriod` | `forceExitAfter` |
| ---------- | ----- | ------------- | ---------------- |
| Kubernetes | 30 s  | `seconds(15)` | 10 s, as it is   |
| Docker     | 10 s  | `seconds(5)`  | `seconds(3)`     |

After Ctrl+C there is no such limit until you press it again. Some platforms stop
a process with the same signal, SIGINT, and kill it soon after. Make them send
SIGTERM instead: on Fly.io with `kill_signal = "SIGTERM"` in `fly.toml`, and in
PM2 with the environment variable `PM2_KILL_SIGNAL=SIGTERM`. Without other settings,
Fly.io then waits 5 seconds and PM2 1.6.

### Leave out `gracefulShutdownPeriod`

Do not set `gracefulShutdownPeriod` on a controller you pass here. The two sound
alike, but that one belongs to the controller and knows nothing of signals:

|                 | `gracePeriod`, here   | `gracefulShutdownPeriod`, on a controller    |
| --------------- | --------------------- | -------------------------------------------- |
| Counts from     | SIGTERM               | The moment that controller starts to close   |
| When it is over | All work is cancelled | Running tasks of that controller are aborted |
| After Ctrl+C    | Not used              | Counts too                                   |

A shorter one on the controller stops tasks before your `gracePeriod` is over. A
longer one delays the abort signal, and the process can end before your tasks get
it.

## Good to know

- **A retry that is waiting is not work.** `withRetry(controller.wrap(f))` holds
  a call outside every controller while it waits for the next attempt. The drain
  does not wait for it, so the process can end before it is tried again, and then
  its promise never settles. A retry that is still tried finds the controller
  closed and fails with `controller-closed`. For work that has to finish its
  retries, use a deferred retry queue (`createDeferredRetryQueue`) and list it
  before its controller.
- **Start `node` directly in a container.** `npm start` or a shell as the first
  process can keep the signal to itself. Your work is then killed without a drain:

  ```dockerfile
  CMD ["node", "app.js"]
  ```

  In an entry script, end with `exec node app.js`.

- `closeOnSignals` returns a function that removes the handlers. Once a signal
  has arrived, it does nothing.
- Your own listeners for the same signals still run. One that calls
  `process.exit()` ends the process before the work is done.
- Call it in the main thread. Node gives no signals to worker threads, so there it
  throws.
- A lot of output to a slow pipe can be cut off when the process ends, as with any
  `process.exit()`. If you need the last lines, wait for your logger in `cleanup`.
- **Windows** delivers Ctrl+C, and the process then ends with status 130. It has
  no SIGTERM: whoever stops the process ends it at once, and nothing can run.
