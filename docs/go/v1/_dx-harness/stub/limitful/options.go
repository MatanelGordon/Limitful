package limitful

import (
	"context"
	"time"
)

// An option can be shared across the constructors that document it.
type (
	RateOption       interface{ rateOption() }
	ThroughputOption interface{ throughputOption() }
	ControllerOption interface {
		RateOption
		ThroughputOption
	}
	GroupedOption         interface{ groupedOption() }
	GroupOption           interface{ groupOption() }
	DynamicOption         interface{ dynamicOption() }
	WorkerOption          interface{ workerOption() }
	AccumulatorOption     interface{ accumulatorOption() }
	WeightedOption        interface{ weightedOption() }
	RetryOption           interface{ retryOption() }
	DeferredRetryOption   interface{ deferredRetryOption() }
	ProbeOption           interface{ probeOption() }
	ProbeFactoryOption    interface{ probeFactoryOption() }
	SynchronizationOption interface{ synchronizationOption() }
)

type (
	rateMark        struct{}
	throughputMark  struct{}
	groupedMark     struct{}
	groupMark       struct{}
	dynamicMark     struct{}
	workerMark      struct{}
	accumulatorMark struct{}
	weightedMark    struct{}
	retryMark       struct{}
	deferredMark    struct{}
	probeMark       struct{}
	factoryMark     struct{}
	syncMark        struct{}
)

func (rateMark) rateOption()               {}
func (throughputMark) throughputOption()   {}
func (groupedMark) groupedOption()         {}
func (groupMark) groupOption()             {}
func (dynamicMark) dynamicOption()         {}
func (workerMark) workerOption()           {}
func (accumulatorMark) accumulatorOption() {}
func (weightedMark) weightedOption()       {}
func (retryMark) retryOption()             {}
func (deferredMark) deferredRetryOption()  {}
func (probeMark) probeOption()             {}
func (factoryMark) probeFactoryOption()    {}
func (syncMark) synchronizationOption()    {}

// Applicability sets, derived from the option tables on each page.
type (
	// WithMaxQueued: rate, throughput, accumulators, deferred retry.
	// Static groups use the Group.MaxQueued field instead.
	maxQueuedOption struct {
		rateMark
		throughputMark
		accumulatorMark
		weightedMark
		deferredMark
	}
	// WithOverflow, WithPreAdmissionTimeout, WithQueueWaitTimeout.
	queueOption struct {
		groupMark
		rateMark
		throughputMark
		accumulatorMark
		weightedMark
	}
	// WithExecutionTimeout.
	executionOption struct {
		groupMark
		rateMark
		throughputMark
	}
	// WithClock: every timed owner.
	clockOption struct {
		rateMark
		throughputMark
		groupedMark
		dynamicMark
		workerMark
		accumulatorMark
		weightedMark
		retryMark
		deferredMark
		probeMark
		syncMark
	}
	// WithSynchronization.
	syncScopeOption struct {
		rateMark
		throughputMark
		groupedMark
		dynamicMark
		workerMark
		accumulatorMark
		weightedMark
	}
	// WithObserver: README § Events and GO-010 give it to every resource
	// owner. Retry and RetryDo are functions, not owners; their options table
	// lists WithOnAttempt as the hook, and retry-decorator.md § Observability
	// "WithObserver for awaited calls" refers to the controller's observer.
	// Round 2 removed retryMark so Retry(.., WithObserver(..)) no longer
	// compiles against the stub, matching the documented table (round 2, S-level).
	observerOption struct {
		rateMark
		throughputMark
		groupedMark
		dynamicMark
		workerMark
		accumulatorMark
		weightedMark
		deferredMark
		probeMark
	}
	// WithAdaptive, WithClassify, WithSafety.
	adaptiveOption struct {
		rateMark
		throughputMark
		workerMark
	}
	// WithSample, WithSampleInterval, WithMaxScalingDelta.
	samplingOption struct {
		groupMark
		rateMark
		workerMark
	}
	workerOnlyOption     struct{ workerMark }
	throughputOnlyOption struct{ throughputMark }
	groupedOnlyOption    struct{ groupedMark }
	globalOption         struct {
		groupedMark
		dynamicMark
	}
	batchOption struct {
		accumulatorMark
		weightedMark
	}
	weightedOnlyOption struct{ weightedMark }
	retryOptionSet     struct {
		retryMark
		deferredMark
	}
	probeOnlyOption   struct{ probeMark }
	factoryOnlyOption struct{ factoryMark }
)

// Shared queue and stage options (controller.md § Common options and defaults).

func WithMaxQueued(n int) maxQueuedOption                           { panic("unimplemented") }
func WithOverflow(policy Overflow) queueOption                      { panic("unimplemented") }
func WithMaxWaiting(n int) queueOption                              { panic("unimplemented") }
func WithPreAdmissionTimeout(d time.Duration) queueOption           { panic("unimplemented") }
func WithQueueWaitTimeout(d time.Duration) queueOption              { panic("unimplemented") }
func WithExecutionTimeout(d time.Duration) executionOption          { panic("unimplemented") }
func WithClock(c Clock) clockOption                                 { panic("unimplemented") }
func WithSynchronization(s SynchronizationScope) syncScopeOption    { panic("unimplemented") }
func WithObserver(fn func(Event)) observerOption                    { panic("unimplemented") }
func WithAdaptive(policy AdaptiveCapacityPolicy) adaptiveOption     { panic("unimplemented") }
func WithClassify(classify func(error) OutcomeClass) adaptiveOption { panic("unimplemented") }
func WithSafety(safety func() (safe, fresh bool)) adaptiveOption    { panic("unimplemented") }
func WithSample(sample func(context.Context, WorkerSnapshot) (int, error)) samplingOption {
	panic("unimplemented")
}
func WithSampleInterval(d time.Duration) samplingOption { panic("unimplemented") }
func WithMaxScalingDelta(n int) samplingOption          { panic("unimplemented") }

// Throughput-only (throughput-controller.md § Options and defaults).

func WithSmooth(on bool) throughputOnlyOption                      { panic("unimplemented") }
func WithMinimumStartSpacing(d time.Duration) throughputOnlyOption { panic("unimplemented") }
func WithQuota(q Quota) throughputOnlyOption                       { panic("unimplemented") }
func WithOverclock(maximum int) throughputOnlyOption               { panic("unimplemented") }

// Grouped and dynamic.

func WithGlobalConcurrency(n int) globalOption       { panic("unimplemented") }
func WithDefaultGroup(name string) groupedOnlyOption { panic("unimplemented") }

// Workers (parallel-workers.md § Options and defaults).

func WithMinWorkers(n int) workerOnlyOption                  { panic("unimplemented") }
func WithSamplerTimeout(d time.Duration) workerOnlyOption    { panic("unimplemented") }
func WithStartupSampling(s StartupSampling) workerOnlyOption { panic("unimplemented") }

// Accumulators (async-accumulator.md § Options and defaults).

func WithMaxBatchSize(n int) batchOption                    { panic("unimplemented") }
func WithMaxConcurrentBatches(n int) batchOption            { panic("unimplemented") }
func WithAccumulationInterval(d time.Duration) batchOption  { panic("unimplemented") }
func WithItemExecutionTimeout(d time.Duration) batchOption  { panic("unimplemented") }
func WithBatchExecutionTimeout(d time.Duration) batchOption { panic("unimplemented") }
func WithLenient(on bool) batchOption                       { panic("unimplemented") }
func WithController(c Controller) batchOption               { panic("unimplemented") }

func WithOverMax(p OverMaxPolicy) weightedOnlyOption { panic("unimplemented") }

// Retry and DeferredRetryQueue (retry-decorator.md § Options and defaults).

func WithAttempts(n int) retryOptionSet                         { panic("unimplemented") }
func WithDelay(d time.Duration) retryOptionSet                  { panic("unimplemented") }
func WithBackoff(fn func(Attempt) time.Duration) retryOptionSet { panic("unimplemented") }
func WithShouldRetry(fn func(error) bool) retryOptionSet        { panic("unimplemented") }
func WithOnAttempt(fn func(Attempt)) retryOptionSet             { panic("unimplemented") }
func WithRetryPriority(p RetryPriority) retryOptionSet          { panic("unimplemented") }
func WithRandom(fn func() float64) retryOptionSet               { panic("unimplemented") }

// Probe and factory (probe.md § Options and defaults).

func WithFreshFor(d time.Duration) probeOnlyOption       { panic("unimplemented") }
func WithRefreshTimeout(d time.Duration) probeOnlyOption { panic("unimplemented") }
func WithHistoryCapacity(n int) probeOnlyOption          { panic("unimplemented") }
func WithScheduler(s ProbeScheduler) probeOnlyOption     { panic("unimplemented") }
func WithMaxConcurrentRefreshes(n int) factoryOnlyOption { panic("unimplemented") }
