# No ParallelWorkers in TypeScript

The TypeScript package has no `ParallelWorkers`
([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
Promises share one thread, so several "workers" in one process would not run CPU
work in parallel.

Use what fits the need:

| You want to | Use |
| --- | --- |
| Limit asynchronous calls | [RateController](./rate-controller.md) |
| Process a list with a limit | [`map`](./controller.md#call-a-function-for-many-items) |
| Combine single requests into bulk calls | [AsyncAccumulator](./async-accumulator.md) |
| Refresh a value periodically | [Probe](./probe.md) |
| Run CPU work in parallel | A worker pool such as [Piscina](https://github.com/piscinajs/piscina) |

## Integrating a real worker pool

```ts
import { createRateController } from "limitful";
import Piscina from "piscina";

const pool = new Piscina({ filename: workerFile, maxThreads: 8 });
const controller = createRateController({ concurrency: 16, maxQueued: 1_000 });

const hashFile = controller.wrap(
  ({ path }: Readonly<{ path: string }>, { signal }) =>
    pool.run({ path }, { signal }),
);
```

The pool owns the threads. Limitful only limits how much work goes into it.
