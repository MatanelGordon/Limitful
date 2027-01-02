# Changelog

## Unreleased

Nothing has been released yet. The first version will contain:

- `RateController`, `ThroughputController` (fixed window, sliding window and token
  bucket, with optional quotas), `GroupedRateController` and `DynamicGroupController`.
- `run`, `wrap`, `slot`, call coalescing and de-duplication on the controllers; `map` on
  `RateController` and `ThroughputController`.
- `retry` with backoff helpers and `DeferredRetryQueue`.
- `AsyncAccumulator` and `WeightedAsyncAccumulator`.
- `Probe`, `ProbeScheduler`, opt-in adaptive capacity, `limitful.sync.LoopThread` and
  `limitful.testing`.
- `InMemorySynchronization`, and the Redis providers in `limitful[redis]` (concurrency
  claims only).
- `synchronization=` on `RateController` and `GroupedRateController`, and on
  `ThroughputController` (loose scopes only). `DynamicGroupController` refuses it.
- A Prometheus collector in `limitful[prometheus]`.

Not included: per-group synchronization on `DynamicGroupController`, `ParallelWorkers`, an OpenTelemetry extra, adaptive limits on
`GroupedRateController`, and `map` on group controllers.
