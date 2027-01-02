package limitful

import (
	"context"
	"time"
)

// Option interfaces. Each constructor accepts one of them, so an option that
// the constructor does not support fails to compile. Limitful implements them
// all; they cannot be implemented elsewhere.
type (
	// RateOption configures [NewRateController].
	RateOption interface{ rateOption() option }
	// ThroughputOption configures [NewThroughputController].
	ThroughputOption interface{ throughputOption() option }
	// GroupOption configures one static group built by [NewGroup].
	GroupOption interface{ groupOption() option }
	// GroupedOption configures [NewGroupedRateController].
	GroupedOption interface{ groupedOption() option }
	// DynamicOption configures [NewDynamicGroupController].
	DynamicOption interface{ dynamicOption() option }
	// WorkerOption configures [NewParallelWorkers].
	WorkerOption interface{ workerOption() option }
	// AccumulatorOption configures [NewAsyncAccumulator].
	AccumulatorOption interface{ accumulatorOption() option }
	// WeightedOption configures [NewWeightedAsyncAccumulator].
	WeightedOption interface{ weightedOption() option }
	// RetryOption configures [Retry] and [RetryDo].
	RetryOption interface{ retryOption() option }
	// DeferredRetryOption configures [NewDeferredRetryQueue].
	DeferredRetryOption interface{ deferredRetryOption() option }
	// ProbeOption configures [NewProbe].
	ProbeOption interface{ probeOption() option }
	// ProbeFactoryOption configures [NewProbeFactory].
	ProbeFactoryOption interface{ probeFactoryOption() option }
	// SynchronizationOption configures [NewInMemorySynchronization].
	SynchronizationOption interface{ synchronizationOption() option }
)

// Sets of utilities that share an option.
type (
	// ControllerOption applies to both rate and throughput controllers.
	ControllerOption interface {
		RateOption
		ThroughputOption
	}
	// BatchOption applies to both accumulators.
	BatchOption interface {
		AccumulatorOption
		WeightedOption
	}
	// QueueBoundOption applies to every owner of a bounded queue.
	QueueBoundOption interface {
		ControllerOption
		BatchOption
		DeferredRetryOption
	}
	// QueueOption applies to every owner of an admission queue.
	QueueOption interface {
		ControllerOption
		GroupOption
		BatchOption
	}
	// ExecutionOption applies to every owner that runs single jobs.
	ExecutionOption interface {
		ControllerOption
		GroupOption
	}
	// ShutdownOption applies to every owner that runs admitted work.
	ShutdownOption interface {
		ControllerOption
		GroupedOption
		DynamicOption
		BatchOption
	}
	// CoordinatedOption applies to every utility that can share its limit.
	CoordinatedOption interface {
		ControllerOption
		GroupedOption
		DynamicOption
		WorkerOption
		BatchOption
	}
	// ObservedOption applies to every utility that emits events.
	ObservedOption interface {
		CoordinatedOption
		DeferredRetryOption
		ProbeOption
	}
	// TimedOption applies to every utility that reads time.
	TimedOption interface {
		ObservedOption
		RetryOption
		ProbeFactoryOption
		SynchronizationOption
	}
	// AdaptiveOption applies to every utility with an adaptable limit.
	AdaptiveOption interface {
		ControllerOption
		WorkerOption
	}
	// SamplingOption applies to every utility with a sampled worker count.
	SamplingOption interface {
		RateOption
		GroupOption
		WorkerOption
	}
	// GlobalOption applies to both grouping controllers.
	GlobalOption interface {
		GroupedOption
		DynamicOption
	}
	// RetryPolicyOption applies to awaited and deferred retries.
	RetryPolicyOption interface {
		RetryOption
		DeferredRetryOption
	}
)

// option is opaque here: the library resolves and validates it.
type option struct{}

// Every option below is accepted by the constructors whose option interface
// its return type contains (go/option.go).

func WithMaxQueued(n int) QueueBoundOption                             { panic("unimplemented") }
func WithOverflow(policy Overflow) QueueOption                         { panic("unimplemented") }
func WithMaxWaiting(n int) QueueOption                                 { panic("unimplemented") }
func WithPreAdmissionTimeout(d time.Duration) QueueOption              { panic("unimplemented") }
func WithQueueWaitTimeout(d time.Duration) QueueOption                 { panic("unimplemented") }
func WithExecutionTimeout(d time.Duration) ExecutionOption             { panic("unimplemented") }
func WithGracefulShutdownPeriod(d time.Duration) ShutdownOption        { panic("unimplemented") }
func WithClock(clock Clock) TimedOption                                { panic("unimplemented") }
func WithObserver(observe func(Event)) ObservedOption                  { panic("unimplemented") }
func WithSynchronization(scope SynchronizationScope) CoordinatedOption { panic("unimplemented") }
func WithAdaptive(policy AdaptiveCapacityPolicy) AdaptiveOption        { panic("unimplemented") }
func WithClassify(classify func(error) OutcomeClass) AdaptiveOption    { panic("unimplemented") }
func WithSafety(safety func() (safe, fresh bool)) AdaptiveOption       { panic("unimplemented") }
func WithSample(sample WorkerSampler) SamplingOption                   { panic("unimplemented") }
func WithSampleInterval(d time.Duration) SamplingOption                { panic("unimplemented") }
func WithMaxScalingDelta(n int) SamplingOption                         { panic("unimplemented") }
func WithMinWorkers(n int) WorkerOption                                { panic("unimplemented") }
func WithSamplerTimeout(d time.Duration) WorkerOption                  { panic("unimplemented") }
func WithStartupSampling(when StartupSampling) WorkerOption            { panic("unimplemented") }
func WithSmooth(on bool) ThroughputOption                              { panic("unimplemented") }
func WithMinimumStartSpacing(d time.Duration) ThroughputOption         { panic("unimplemented") }
func WithQuota(quota Quota) ThroughputOption                           { panic("unimplemented") }
func WithGlobalConcurrency(n int) GlobalOption                         { panic("unimplemented") }
func WithDefaultGroup(name string) GroupedOption                       { panic("unimplemented") }
func WithMaxConcurrentBatches(n int) BatchOption                       { panic("unimplemented") }
func WithItemExecutionTimeout(d time.Duration) BatchOption             { panic("unimplemented") }
func WithBatchExecutionTimeout(d time.Duration) BatchOption            { panic("unimplemented") }
func WithLenient(on bool) BatchOption                                  { panic("unimplemented") }
func WithController(controller Controller) BatchOption                 { panic("unimplemented") }
func WithMaxBatchSize(n int) WeightedOption                            { panic("unimplemented") }
func WithAttempts(n int) RetryPolicyOption                             { panic("unimplemented") }
func WithDelay(d time.Duration) RetryPolicyOption                      { panic("unimplemented") }
func WithBackoff(backoff Backoff) RetryPolicyOption                    { panic("unimplemented") }
func WithShouldRetry(should func(error) bool) RetryPolicyOption        { panic("unimplemented") }
func WithOnAttempt(fn func(Attempt)) RetryPolicyOption                 { panic("unimplemented") }
func WithRetryPriority(priority RetryPriority) RetryPolicyOption       { panic("unimplemented") }
func WithRandom(random func() float64) RetryPolicyOption               { panic("unimplemented") }
func WithFreshFor(d time.Duration) ProbeOption                         { panic("unimplemented") }
func WithRefreshTimeout(d time.Duration) ProbeOption                   { panic("unimplemented") }
func WithHistoryCapacity(n int) ProbeOption                            { panic("unimplemented") }
func WithScheduler(scheduler ProbeScheduler) ProbeOption               { panic("unimplemented") }
func WithMaxConcurrentRefreshes(n int) ProbeFactoryOption              { panic("unimplemented") }

// WorkerSampler returns the number of workers wanted now.
type WorkerSampler func(ctx context.Context, now WorkerSnapshot) (int, error)

// StartupSampling says when the first sample runs.
type StartupSampling int

const (
	SamplingImmediate StartupSampling = iota
	SamplingDeferred
)
