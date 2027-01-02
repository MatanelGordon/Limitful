# ParallelWorkers — intentionally absent from TypeScript

> Competing draft; see [README.md](./README.md). This preserves the accepted
> TypeScript omission recorded by D-216; it does not change the C# utility.

Limitful does not expose `ParallelWorkers` in TypeScript.

The portable utility models several recurring workers executing in parallel and
scales their count from samples. In ordinary JavaScript, several promise
callbacks still execute on one event-loop thread. Naming them workers suggests
CPU parallelism that the runtime does not provide.

The TypeScript-native replacements are specific to the actual need:

| Need                        | Use                                                                            |
| --------------------------- | ------------------------------------------------------------------------------ |
| Bound unsettled async I/O   | [`RateController`](./rate-controller.md)                                       |
| Batch asynchronous requests | [`AsyncAccumulator`](./async-accumulator.md)                                   |
| Refresh periodic values     | [`Probe`](./probe.md) and `ProbeScheduler`                                     |
| Run CPU work in parallel    | A worker-thread pool such as [`Piscina`](https://github.com/piscinajs/piscina) |
| Scale service replicas      | The deployment platform, using exported metrics                                |

## Integrating a real worker pool

```ts
import Piscina from "piscina";

const pool = new Piscina({
  filename: workerModuleUrl,
  minThreads: 1,
  maxThreads: 8,
});

const submissions = createRateController({
  concurrency: 16,
  maxQueued: 1_000,
});

const hashFile = submissions.wrap(
  ({ path }: Readonly<{ path: string }>, { signal }) =>
    pool.run({ path }, { signal }),
);
```

The pool owns threads, worker failure, and CPU scheduling. Limitful optionally
bounds admission into it. This boundary is honest about which component creates
parallel execution.

No worker abstraction should ship, in `@limitful/node` or elsewhere, until there is
a concrete cross-pool contract that adds value beyond established worker-pool libraries.
