// Package limitful keeps a service inside the limits of what it depends on. It
// queues work in bounded queues, runs it at a pace you choose, and reports every
// outcome as an ordinary Go error.
//
// # Limiting work
//
// A [Controller] decides when a function may run. A [RateController] runs at
// most a fixed number of functions at once and queues the others:
//
//	queries, err := limitful.NewRateController(8, limitful.WithMaxQueued(100))
//	...
//	defer queries.Close(limitful.Drain)
//	err = queries.Do(ctx, func(ctx context.Context) error { return save(ctx, order) })
//
// Create a controller once and share it. [Call] returns a value from the
// function, [Wrap] and [WrapDo] turn a function into a limited one with the same
// use, and [Named] labels the events of one operation. A queue is always
// bounded; a full one refuses the job unless [WithOverflow] says to wait.
//
// # Retrying
//
// [Retry] and [RetryDo] repeat a failing function. Put them around the
// controller, so that no capacity is held between two attempts. A
// [DeferredRetryQueue] does the same in the background.
//
// # Measuring
//
// A [Probe] refreshes a measurement periodically and says how old it is, for
// decisions that must not wait for a measurement.
//
// # Errors
//
// A failure of your own function is a [*TaskError]. A refusal, a timeout or a
// cancellation by Limitful is an [*Error] whose category is one of the Err
// variables, to be tested with [errors.Is], and whose [Stage] says how far the
// job had come. Constructors return [ErrInvalidConfig] and never panic.
//
// # Options and lifetime
//
// Constructors take the defining limit as a parameter and the rest as With
// options, each with a safe default. What has a Close method owns goroutines or
// queued jobs: close it, users before what they use. The package never logs.
// Watch it through [WithObserver], Subscribe and Snapshot.
//
// Every utility reads time from a [Clock], so tests can run on virtual time with
// testing/synctest or with the ManualClock of package limitfultest.
package limitful
