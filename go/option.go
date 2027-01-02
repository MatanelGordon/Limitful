package limitful

import (
	"errors"
	"fmt"
	"reflect"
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
	}
	// ObservedOption applies to every utility that emits events.
	ObservedOption interface {
		CoordinatedOption
		BatchOption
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
		GroupOption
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

// option is one setting. It implements every option interface; the With
// functions narrow it to the interfaces of the utilities that support it.
type option struct {
	name string
	// problem is what is wrong with the value, or empty.
	problem string
	apply   func(*config)
}

func (o option) rateOption() option            { return o }
func (o option) throughputOption() option      { return o }
func (o option) groupOption() option           { return o }
func (o option) groupedOption() option         { return o }
func (o option) dynamicOption() option         { return o }
func (o option) workerOption() option          { return o }
func (o option) accumulatorOption() option     { return o }
func (o option) weightedOption() option        { return o }
func (o option) retryOption() option           { return o }
func (o option) deferredRetryOption() option   { return o }
func (o option) probeOption() option           { return o }
func (o option) probeFactoryOption() option    { return o }
func (o option) synchronizationOption() option { return o }

// config holds the value of every option. Each utility reads the fields its
// option interface can set.
type config struct {
	given map[string]bool

	maxQueued            int
	overflow             Overflow
	maxWaiting           int
	preAdmissionTimeout  time.Duration
	queueWaitTimeout     time.Duration
	executionTimeout     time.Duration
	gracefulShutdown     time.Duration
	clock                Clock
	observer             func(Event)
	scope                SynchronizationScope
	adaptive             AdaptiveCapacityPolicy
	classify             func(error) OutcomeClass
	safety               func() (safe, fresh bool)
	sample               WorkerSampler
	sampleInterval       time.Duration
	samplerTimeout       time.Duration
	startupSampling      StartupSampling
	maxScalingDelta      int
	minWorkers           int
	smooth               bool
	minimumStartSpacing  time.Duration
	quota                Quota
	globalConcurrency    int
	defaultGroup         string
	maxConcurrentBatches int
	itemTimeout          time.Duration
	batchTimeout         time.Duration
	lenient              bool
	controller           Controller
	maxBatchSize         int
	attempts             int
	delay                time.Duration
	backoff              Backoff
	shouldRetry          func(error) bool
	onAttempt            func(Attempt)
	retryPriority        RetryPriority
	random               func() float64
	freshFor             time.Duration
	refreshTimeout       time.Duration
	historyCapacity      int
	scheduler            ProbeScheduler
	maxRefreshes         int
}

// has reports whether the caller set the named option.
func (c *config) has(name string) bool { return c.given[name] }

// resolve applies options in order. The last value of an option wins, so only
// that value is validated. Each utility then checks combinations itself.
func resolve[O any](options []O, read func(O) option) (*config, error) {
	c := &config{
		given:                make(map[string]bool, len(options)),
		maxQueued:            defaultMaxQueued,
		clock:                systemClock{},
		maxScalingDelta:      1,
		minWorkers:           1,
		sampleInterval:       time.Second,
		maxConcurrentBatches: 1,
		attempts:             defaultAttempts,
		delay:                defaultDelay,
		historyCapacity:      1,
	}
	final := make(map[string]int, len(options))
	resolved := make([]option, len(options))
	var problems []error
	for i, o := range options {
		if isNil(o) {
			problems = append(problems, fmt.Errorf("option %d is nil", i+1))
			continue
		}
		resolved[i] = read(o)
		final[resolved[i].name] = i
	}
	for i, o := range resolved {
		if o.apply == nil || final[o.name] != i {
			continue
		}
		if o.problem != "" {
			problems = append(problems, fmt.Errorf("%s: %s", o.name, o.problem))
			continue
		}
		o.apply(c)
		c.given[o.name] = true
	}
	if len(problems) > 0 {
		return nil, configError(errors.Join(problems...))
	}
	return c, nil
}

const (
	defaultMaxQueued = 1024
	defaultAttempts  = 3
	defaultDelay     = 100 * time.Millisecond
)

// configError wraps cause, which names the refused setting.
func configError(cause error) error { return &Error{Kind: ErrInvalidConfig, Cause: cause} }

// invalid reports a refused setting, for example
// invalid("concurrency", "must be positive, got %d", n).
func invalid(setting, format string, args ...any) error {
	return configError(fmt.Errorf(setting+": "+format, args...))
}

// isNil reports whether v is nil or an interface holding a nil value.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	switch value := reflect.ValueOf(v); value.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return value.IsNil()
	}
	return false
}

func positive(n int) string {
	if n <= 0 {
		return fmt.Sprintf("must be positive, got %d", n)
	}
	return ""
}

func positiveDuration(d time.Duration) string {
	if d <= 0 {
		return fmt.Sprintf("must be positive, got %v", d)
	}
	return ""
}

func notNil(v any) string {
	if isNil(v) {
		return "must not be nil"
	}
	return ""
}
