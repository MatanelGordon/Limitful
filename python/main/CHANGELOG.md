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
- `synchronization=` on `RateController` (any scope) and `ThroughputController` (loose
  scopes only). The group controllers refuse it.
- A Prometheus collector in `limitful[prometheus]`.

Not included: `ParallelWorkers`, an OpenTelemetry extra, adaptive limits on group
controllers, and `map` on group controllers.
