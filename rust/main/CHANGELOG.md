# Changelog

All notable changes to the `limitful` crate are recorded in this file. The
format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
the crate follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

The first release: Limitful for Rust, v1.

### Added

- `RateController`: at most N jobs in flight. It has a bounded queue of 1,024
  jobs by default, an overflow policy (`Overflow::Reject`, `Wait` or
  `UnboundedWait`), and a `concurrency_sampler` that can lower the number of
  jobs in flight below the ceiling while the controller runs.
- `ThroughputController`: at most N credits started per period. It has the
  `FixedWindow`, `SlidingWindow` and token bucket strategies, a `cost` per job,
  `Pacing::Smooth`, `minimum_start_spacing`, a `Quota` with `adjust_quota`, and
  `update` for a running controller.
- `DynamicGroupController`: a limit per runtime key. Each group gets a rate or
  a throughput policy, idle groups expire, the number of live groups is
  capped, and a global ceiling can span all groups.
- `AsyncAccumulator`: many callers submit one item each, and one batch call
  serves them. `weigh_by` closes batches by weight instead of by count. It
  has `flush`, three ways to match results to inputs (`Correlation`), an
  optional controller for the batch calls, and a `compensate` function for
  results whose callers had left.
- `Retry`: repeats an operation outside a controller, so that no slot is held
  during a wait. It takes a fixed delay, a backoff function or a schedule, and
  a `classify` function that decides which failures to repeat.
- One submission surface on every controller: `run`, `run_with`, `spawn`,
  `spawn_with`, `wrap`, `can_start_now` and `estimated_start_at`, and the
  sealed `Controller` trait for generic code.
- `JobOptions`: an id, a priority, a cost, a start deadline
  (`StartDeadline::within` or `at`) and a cancellation token for one job.
- `Controlled` wrappers with `name` and `deduplicate_by`, and shared calls
  with `share_job_by`: concurrent calls with the same key share one job and
  its outcome. A wrapped function is called when its job starts, so a job
  that is refused has run none of it.
- `JobHandle` for jobs that run as a task of their own, with `cancel` and
  `detach`.
- A timeout for each stage: `pre_admission_timeout`, `queue_wait_timeout` and
  `execution_timeout`.
- Shutdown with `close(Shutdown::Drain)` or `close(Shutdown::CancelPending)`,
  `closed()` to wait for it, and `graceful_shutdown_period` to bound running
  work.
- `Error<E>`, which keeps your error type in `Error::Task(E)` and names the
  stage of every timeout and cancellation, and `ConfigError` for builders.
- `ControllerEvent` listeners through `on_event` and `subscribe`, and
  `snapshot()` for a utility's state at one moment.
- `Clock`, with `TokioClock` as the default and `ManualClock` for tests.

The crate needs Rust 1.86 and tokio 1.49 or newer.
