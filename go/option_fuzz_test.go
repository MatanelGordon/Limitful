package limitful_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// choose returns up to four of the options that a utility accepts, each with a
// value from the tape.
func choose[O any](s *tape, offered []func(*tape) O) []O {
	var chosen []O
	for range s.next(5) {
		chosen = append(chosen, offered[s.next(len(offered))](s))
	}
	return chosen
}

func duration(s *tape) time.Duration { return time.Duration(s.number()) }
func integer(s *tape) int            { return int(s.number()) }

func overflowOf(s *tape) limitful.Overflow { return limitful.Overflow(s.next(6) - 1) }

func strategyOf(s *tape) limitful.ThroughputStrategy {
	switch s.next(16) {
	case 0:
		return limitful.ThroughputStrategy{}
	case 1, 2, 3, 4, 5:
		return limitful.FixedWindow()
	case 6, 7, 8, 9, 10:
		return limitful.SlidingWindow()
	}
	return limitful.TokenBucket(integer(s))
}

func quotaOf(s *tape) limitful.Quota {
	switch s.next(4) {
	case 0:
		return limitful.ManualQuota(integer(s))
	case 1:
		return limitful.RefillQuota(integer(s), integer(s), duration(s))
	case 2:
		return limitful.ResetQuota(integer(s), duration(s))
	}
	return limitful.Quota{}
}

func sampleOf(s *tape) limitful.WorkerSampler {
	n := integer(s)
	return func(context.Context, limitful.WorkerSnapshot) (int, error) { return n, nil }
}

func policyOf(s *tape) limitful.AdaptiveCapacityPolicy {
	return limitful.DefaultOverclockPolicy(integer(s))
}

var rateOptions = []func(*tape) limitful.RateOption{
	func(s *tape) limitful.RateOption { return limitful.WithMaxQueued(integer(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithOverflow(overflowOf(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithMaxWaiting(integer(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithPreAdmissionTimeout(duration(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithQueueWaitTimeout(duration(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithExecutionTimeout(duration(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithGracefulShutdownPeriod(duration(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithSample(sampleOf(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithSampleInterval(duration(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithMaxScalingDelta(integer(s)) },
	func(s *tape) limitful.RateOption { return limitful.WithAdaptive(policyOf(s)) },
}

var throughputOptions = []func(*tape) limitful.ThroughputOption{
	func(s *tape) limitful.ThroughputOption { return limitful.WithMaxQueued(integer(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithOverflow(overflowOf(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithMaxWaiting(integer(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithPreAdmissionTimeout(duration(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithQueueWaitTimeout(duration(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithExecutionTimeout(duration(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithGracefulShutdownPeriod(duration(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithSmooth(s.next(2) == 1) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithMinimumStartSpacing(duration(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithQuota(quotaOf(s)) },
	func(s *tape) limitful.ThroughputOption { return limitful.WithAdaptive(policyOf(s)) },
}

var workerOptions = []func(*tape) limitful.WorkerOption{
	func(s *tape) limitful.WorkerOption { return limitful.WithSample(sampleOf(s)) },
	func(s *tape) limitful.WorkerOption { return limitful.WithSampleInterval(duration(s)) },
	func(s *tape) limitful.WorkerOption { return limitful.WithSamplerTimeout(duration(s)) },
	func(s *tape) limitful.WorkerOption { return limitful.WithMaxScalingDelta(integer(s)) },
	func(s *tape) limitful.WorkerOption { return limitful.WithMinWorkers(integer(s)) },
	func(s *tape) limitful.WorkerOption {
		return limitful.WithStartupSampling(limitful.StartupSampling(s.next(4) - 1))
	},
}

var batchOptions = []func(*tape) limitful.AccumulatorOption{
	func(s *tape) limitful.AccumulatorOption { return limitful.WithMaxQueued(integer(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithOverflow(overflowOf(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithMaxWaiting(integer(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithPreAdmissionTimeout(duration(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithQueueWaitTimeout(duration(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithMaxConcurrentBatches(integer(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithItemExecutionTimeout(duration(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithBatchExecutionTimeout(duration(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithGracefulShutdownPeriod(duration(s)) },
	func(s *tape) limitful.AccumulatorOption { return limitful.WithLenient(s.next(2) == 1) },
}

var deferredOptions = []func(*tape) limitful.DeferredRetryOption{
	func(s *tape) limitful.DeferredRetryOption { return limitful.WithMaxQueued(integer(s)) },
	func(s *tape) limitful.DeferredRetryOption { return limitful.WithAttempts(integer(s)) },
	func(s *tape) limitful.DeferredRetryOption { return limitful.WithDelay(duration(s)) },
	func(s *tape) limitful.DeferredRetryOption {
		return limitful.WithRetryPriority(limitful.RetryPriorityProbabilistic(float64(s.next(5)-1) / 2))
	},
}

var probeOptions = []func(*tape) limitful.ProbeOption{
	func(s *tape) limitful.ProbeOption { return limitful.WithFreshFor(duration(s)) },
	func(s *tape) limitful.ProbeOption { return limitful.WithRefreshTimeout(duration(s)) },
	func(s *tape) limitful.ProbeOption { return limitful.WithHistoryCapacity(integer(s)) },
}

// built checks what a constructor answered: a usable value, or a refusal of the
// configuration and nothing.
func built[T any](t *testing.T, value *T, err error) bool {
	t.Helper()
	switch {
	case err == nil && value != nil:
		return true
	case !errors.Is(err, limitful.ErrInvalidConfig) || value != nil:
		t.Errorf("got %v and %v, want a value or an ErrInvalidConfig", value, err)
	}
	return false
}

// cancelledOrDone judges the outcome of work whose context has been cancelled.
func cancelledOrDone(t *testing.T, err error) {
	t.Helper()
	if err != nil && !errors.Is(err, limitful.ErrCancelled) {
		t.Errorf("got %v, want a success or a cancellation", err)
	}
}

// use gives a controller some work, takes it back and closes the controller.
func use(t *testing.T, c interface {
	limitful.Controller
	Close(limitful.ShutdownMode)
}) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var callers sync.WaitGroup
	for range 3 {
		callers.Go(func() { _ = c.Do(ctx, nothing) })
		synctest.Wait()
	}
	cancel()
	callers.Wait()
	c.Close(limitful.CancelPending)
}

func buildRate(t *testing.T, s *tape) {
	c, err := limitful.NewRateController(integer(s), choose(s, rateOptions)...)
	if built(t, c, err) {
		use(t, c)
	}
}

func buildThroughput(t *testing.T, s *tape) {
	c, err := limitful.NewThroughputController(integer(s), duration(s), strategyOf(s), choose(s, throughputOptions)...)
	if built(t, c, err) {
		use(t, c)
	}
}

func buildGrouped(t *testing.T, s *tape) {
	options := []limitful.GroupOption{limitful.MaxQueued(integer(s))}
	var global []limitful.GroupedOption
	if s.next(2) == 1 {
		global = append(global, limitful.WithGlobalConcurrency(integer(s)))
	}
	groups := []limitful.Group[string]{limitful.NewGroup("a", integer(s), input("a"), options...)}
	c, err := limitful.NewGroupedRateController(groups, global...)
	if built(t, c, err) {
		ctx, cancel := context.WithCancel(t.Context())
		done := submit(ctx, c.For("a"), nothing)
		synctest.Wait()
		cancel()
		cancelledOrDone(t, <-done)
		c.Close(limitful.CancelPending)
	}
}

func buildDynamic(t *testing.T, s *tape) {
	var policy limitful.GroupConfig
	if s.next(2) == 0 {
		policy = limitful.ConcurrencyGroup(integer(s), limitful.MaxQueued(integer(s)), choose(s, rateOptions)...)
	} else {
		policy = limitful.ThroughputGroup(integer(s), duration(s), strategyOf(s), limitful.MaxQueued(integer(s)),
			choose(s, throughputOptions)...)
	}
	c, err := limitful.NewDynamicGroupController(sameKey, policy, duration(s), integer(s))
	if built(t, c, err) {
		ctx, cancel := context.WithCancel(t.Context())
		done := submit(ctx, c.For("a"), nothing)
		synctest.Wait()
		cancel()
		cancelledOrDone(t, <-done)
		c.Close(limitful.CancelPending)
	}
}

// buildWorkers runs a pool only if its goroutines are few: many workers are
// what the caller asked for, and not a fault.
func buildWorkers(t *testing.T, s *tape) {
	stop := make(chan struct{})
	work := func(context.Context) error { <-stop; return nil }
	most := integer(s)
	p, err := limitful.NewParallelWorkers(work, most, choose(s, workerOptions)...)
	if !built(t, p, err) || most > 64 {
		return
	}
	ran := make(chan error, 1)
	go func() { ran <- p.Run(t.Context()) }()
	synctest.Wait()
	go p.Close()
	synctest.Wait()
	close(stop)
	<-p.Done()
	wantNil(t, <-ran)
}

func buildAccumulator(t *testing.T, s *tape) {
	batch := func(_ context.Context, items []int) (outcomes, error) { return timesTen(items), nil }
	var a accumulator
	if s.next(2) == 0 {
		plain, err := limitful.NewAsyncAccumulator(batch, integer(s), duration(s), choose(s, batchOptions)...)
		if !built(t, plain, err) {
			return
		}
		a = plain
	} else {
		var options []limitful.WeightedOption
		if s.next(2) == 1 {
			options = append(options, limitful.WithMaxBatchSize(integer(s)))
		}
		weight := integer(s)
		weighted, err := limitful.NewWeightedAsyncAccumulator(batch, integer(s), func(int) int { return weight },
			duration(s), limitful.OverMaxPolicy(s.next(4)-1), options...)
		if !built(t, weighted, err) {
			return
		}
		a = weighted
	}
	ctx, cancel := context.WithCancel(t.Context())
	var callers sync.WaitGroup
	for item := range 3 {
		callers.Go(func() { _, _ = a.Submit(ctx, item) })
		synctest.Wait()
	}
	cancel()
	callers.Wait()
	a.Close(limitful.CancelPending)
}

// buildRetries fails once, so that the delay and the priority are used.
func buildRetries(t *testing.T, s *tape) {
	options := choose(s, deferredOptions[1:3])
	failOnce := func() func(context.Context) error {
		failed := false
		return func(context.Context) error {
			if failed {
				return nil
			}
			failed = true
			return errRetryOffline
		}
	}

	var awaited []limitful.RetryOption
	for _, o := range options {
		awaited = append(awaited, o.(limitful.RetryOption)) //nolint:forcetypeassert // these two serve both
	}
	ctx, cancel := context.WithCancel(t.Context())
	returned := make(chan error, 1)
	go func() { returned <- limitful.RetryDo(ctx, failOnce(), awaited...) }()
	synctest.Wait()
	cancel()
	// One attempt only, or a refused option, ends in its own error.
	if err := <-returned; !errors.Is(err, errRetryOffline) && !errors.Is(err, limitful.ErrInvalidConfig) {
		cancelledOrDone(t, err)
	}

	q, err := limitful.NewDeferredRetryQueue(func(limitful.Event) {}, choose(s, deferredOptions)...)
	if built(t, q, err) {
		_ = q.Submit(t.Context(), failOnce())
		synctest.Wait()
		q.Close(limitful.CancelPending)
	}
}

func buildProbe(t *testing.T, s *tape) {
	read := func(context.Context) (int, error) { return 1, nil }
	var shared []limitful.ProbeFactoryOption
	if s.next(2) == 1 {
		shared = append(shared, limitful.WithMaxConcurrentRefreshes(integer(s)))
	}
	options := choose(s, probeOptions)
	f, err := limitful.NewProbeFactory(shared...)
	if built(t, f, err) {
		defer f.Close()
		if s.next(2) == 1 {
			options = append(options, limitful.WithScheduler(f.Scheduler()))
		}
	}
	p, err := limitful.NewProbe(read, duration(s), options...)
	if built(t, p, err) {
		synctest.Wait()
		p.Snapshot()
		p.History()
		p.Close()
	}
}

// RC-015, PW-029, PB-014: whatever numbers and combinations a caller configures, a constructor
// does not panic. It returns ErrInvalidConfig, or something that takes work and
// closes, leaving no goroutine behind.
func FuzzConstructorOptions(f *testing.F) {
	builders := []func(*testing.T, *tape){
		buildRate, buildThroughput, buildGrouped, buildDynamic,
		buildWorkers, buildAccumulator, buildRetries, buildProbe,
	}
	seed(f, 600, 120)
	f.Fuzz(func(t *testing.T, data []byte) {
		synctest.Test(t, func(t *testing.T) {
			s := tape(data)
			builders[s.next(len(builders))](t, &s)
		})
	})
}
