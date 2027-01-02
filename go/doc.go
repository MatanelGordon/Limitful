// Package limitful decides when your functions may run: at most so many at a
// time, or so many per period, with a bounded queue for the rest. It also
// batches, retries, measures and runs workers, and reports every outcome as an
// ordinary Go error.
//
// # Limiting work
//
// A [Controller] runs a function once its limit allows that, and returns the
// function's outcome:
//
//	queries, err := limitful.NewRateController(8, limitful.WithMaxQueued(100))
//	...
//	defer queries.Close(limitful.Drain)
//	err = queries.Do(ctx, func(ctx context.Context) error { return save(ctx, order) })
//
// Create a controller once and share it.
//
//   - [RateController] runs at most a fixed number of functions at once.
//   - [ThroughputController] starts at most a number per period. Choose
//     [FixedWindow], [SlidingWindow] or [TokenBucket].
//   - [GroupedRateController] gives each of a few known groups its own limit.
//   - [DynamicGroupController] gives each key its own limit, for keys such as
//     tenants that are known only at run time.
//
// [Call] returns a value from the function. [Wrap] and [WrapDo] turn a function
// into a limited one with the same use; with [WithDeduplicateBy] it refuses a
// call that is already queued, and with [WithShareJobBy] equal calls share one
// job. [Map] runs a function for each of many inputs. [Named] labels the events
// of one operation.
//
// The function runs on a goroutine of its own, with a context derived from the
// caller's. When the caller's context ends, Do returns at once, and a function
// that has started may still be running. So do not read variables that it writes
// after an error. Call hands the value over safely.
//
// # Batching
//
// [AsyncAccumulator] collects single items from many callers into one call of a
// batch function and gives every caller its own outcome.
// [WeightedAsyncAccumulator] bounds the batches by weight, such as bytes.
//
// # Retrying
//
// [Retry] and [RetryDo] repeat a failing function. Put them around the
// controller, so that no capacity is held between two attempts. A
// [DeferredRetryQueue] does the same in the background.
//
// # Running workers and measuring
//
// [ParallelWorkers] calls one function over and over on several workers, whose
// number may follow a [WorkerSampler]. A [Probe] refreshes a measurement
// periodically and says how old it is, for decisions that must not wait for a
// measurement. A [ProbeFactory] lets many probes share one timer.
//
// # Changing and sharing a limit
//
// [WithAdaptive] lets an [AdaptiveCapacityPolicy], such as
// [DefaultOverclockPolicy], move a limit below the fixed ceiling that the
// controller or a group of it was given. [WithSynchronization] shares a limit with everything that
// uses the same [SynchronizationScope]. [InMemorySynchronization] does that inside
// one process, and the module github.com/MatanelGordon/Limitful/go/redis between
// processes. Both are off unless you ask for them.
//
// # Queues
//
// Every queue is bounded, by 1024 jobs unless [WithMaxQueued] says otherwise. A
// full one refuses the job with [ErrQueueFull], unless [WithOverflow] says to
// wait. With [WithSynchronization] a queue can hold more than its bound, as
// described there. Queued jobs live in memory and do not survive the process.
//
// # Errors
//
// A failure of your own function is a [*TaskError]. A refusal, a timeout or a
// cancellation by Limitful is an [*Error] whose category is one of the Err
// variables, to be tested with [errors.Is], and whose [Stage] says how far the
// job had come. A retry that used every attempt returns a
// [*RetryExhaustedError]. Constructors return [ErrInvalidConfig] and never panic.
//
// # Options and lifetime
//
// Constructors take the defining limit as a parameter and the rest as With
// options, each with a safe default. What has a Close method owns goroutines or
// queued jobs: close it, users before what they use. [Drain] runs the queued jobs
// first, and [CancelPending] cancels them. The package never listens for process
// signals: the program decides which signal closes what.
//
// The package never logs. Watch it through [WithObserver], Subscribe and
// Snapshot. The modules github.com/MatanelGordon/Limitful/go/opentelemetry and
// github.com/MatanelGordon/Limitful/go/prometheus export what these report, and
// github.com/MatanelGordon/Limitful/go/grpc has interceptors.
//
// Every utility reads time from a [Clock], so tests can run on virtual time with
// testing/synctest or with the ManualClock of package limitfultest.
package limitful
