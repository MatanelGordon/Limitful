# Changelog

## 0.1.0

The first release.

### Features

- `createRateController` limits how many calls run at a time.
- `createThroughputController` limits how many calls start per period, with a sliding window, a fixed window or a token bucket. Calls can have different costs, and a quota can be added.
- `createGroupedRateController` gives each of a fixed set of groups its own limit, with an optional limit for all groups together.
- `createDynamicGroupController` creates a limit for each key, such as a tenant, when the key is first used, and removes it when it is idle.
- `withRetry` repeats failed calls, with a fixed or an exponential delay. `createDeferredRetryQueue` does it in the background.
- `createAsyncAccumulator` turns many single items into batches, bounded by size or weight.
- `createProbe` keeps a value up to date and knows how old it is. `createProbeScheduler` shares one timer between probes.
- `createInMemorySynchronization` lets several controllers of one process share a limit. The `SynchronizationProvider` and `SynchronizationScope` types are the contract for providers that share limits between processes.
- `createDefaultOverclockPolicy` and `createAdaptivePolicy` let the limit of a rate or throughput controller follow the load, up to a fixed ceiling.
- Calls resolve to typed results. `orThrow()` gives an exception instead.
- Every queue is bounded. Calls accept an abort signal, a priority and a start deadline.
- Every utility accepts a `clock`, so tests do not have to wait.
