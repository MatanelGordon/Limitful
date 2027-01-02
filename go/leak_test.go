package limitful_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// The tests of this file close each utility while it is busy and expect that
// nothing stays behind. synctest.Test fails by itself when a goroutine does.
// A pending timer would go unnoticed, so the injected clock counts them.
//
// Not repeated here, because other tests already check both: the adaptation of
// a controller (TestRateAdaptationLeavesNoTimer,
// TestCloseEndsTheAdaptationOfAllGroups), a drained accumulator
// (TestAccumulatorLeavesNoTimer), an idle or drained probe and factory
// (TestProbeFollowsTheInjectedClock, TestFactoryCloseEndsItsProbes), a drained
// deferred retry queue (TestOneTimerServesTheEarliestRetry) and awaited retries
// (TestACancelledWaitLeavesNoTimer). The grpc, prometheus and opentelemetry
// adapters start no goroutine and no timer.

func leakFree(t *testing.T, test func(t *testing.T, clock *limitfultest.ManualClock)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		test(t, clock)
		synctest.Wait()
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers left after Close", n)
		}
	})
}

// follow reads a subscription on its own goroutine, which stays behind unless
// the owner ends the stream.
func follow(s *limitful.Subscription) {
	go func() {
		for range s.Events {
		}
	}()
}

// ending is one way to shut an owner down.
type ending struct {
	mode limitful.ShutdownMode
	// late lets the graceful period end while a function still runs.
	late bool
}

var endings = map[string]ending{
	"drain":          {mode: limitful.Drain},
	"cancel pending": {mode: limitful.CancelPending},
	"grace expired":  {mode: limitful.Drain, late: true},
}

const grace = time.Minute

// shutDown closes an owner while release's functions are still running, and
// moves the clock for what a drain has yet to start.
func shutDown(t *testing.T, clock *limitfultest.ManualClock, how ending, close func(limitful.ShutdownMode), release func()) {
	t.Helper()
	closed := make(chan struct{})
	go func() {
		defer func() { closed <- struct{}{} }()
		close(how.mode)
	}()
	synctest.Wait()
	if how.late {
		clock.Advance(grace)
		synctest.Wait()
	}
	release()
	for range 10 {
		synctest.Wait()
		select {
		case <-closed:
			return
		default:
			clock.Advance(time.Second)
		}
	}
	t.Fatal("Close did not return")
}

// overfill leaves the controller with more work than it can run: with room for one
// queued job, one function runs, one job is queued and one caller waits.
func overfill(t *testing.T, c limitful.Controller) (release func()) {
	t.Helper()
	held := make(chan struct{})
	for _, fn := range []func(context.Context) error{
		func(context.Context) error { <-held; return nil }, nothing, nothing,
	} {
		submit(t.Context(), c, fn)
		synctest.Wait()
	}
	return func() { close(held) }
}

func TestRateControllerLeavesNothing(t *testing.T) {
	for name, how := range endings {
		t.Run(name, func(t *testing.T) {
			leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
				c := newRate(t, 1, limitful.WithClock(clock), limitful.WithMaxQueued(1),
					limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1),
					limitful.WithPreAdmissionTimeout(time.Hour), limitful.WithQueueWaitTimeout(time.Hour),
					limitful.WithExecutionTimeout(time.Hour), limitful.WithGracefulShutdownPeriod(grace),
					limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return 1, nil }),
					limitful.WithSampleInterval(time.Hour))
				follow(c.Subscribe(1))
				release := overfill(t, c)
				if n := clock.Pending(); n < 4 {
					t.Fatalf("%d timers armed, so the test shows too little", n)
				}
				shutDown(t, clock, how, c.Close, release)
			})
		})
	}
}

func TestThroughputControllerLeavesNothing(t *testing.T) {
	for name, how := range endings {
		t.Run(name, func(t *testing.T) {
			leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
				c := newThroughput(t, 1, time.Second, limitful.TokenBucket(1), limitful.WithClock(clock),
					limitful.WithQuota(limitful.RefillQuota(5, 1, time.Second)),
					limitful.WithMinimumStartSpacing(time.Millisecond), limitful.WithMaxQueued(1),
					limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1),
					limitful.WithPreAdmissionTimeout(time.Hour), limitful.WithQueueWaitTimeout(time.Hour),
					limitful.WithExecutionTimeout(time.Hour), limitful.WithGracefulShutdownPeriod(grace))
				follow(c.Subscribe(1))
				release := overfill(t, c)
				if n := clock.Pending(); n < 4 { // one of them wakes the queue for the rate
					t.Fatalf("%d timers armed, so the test shows too little", n)
				}
				shutDown(t, clock, how, c.Close, release)
			})
		})
	}
}

func TestGroupedControllerLeavesNothing(t *testing.T) {
	for name, how := range endings {
		t.Run(name, func(t *testing.T) {
			leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
				options := []limitful.GroupOption{
					limitful.MaxQueued(1), limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1),
					limitful.WithPreAdmissionTimeout(time.Hour), limitful.WithQueueWaitTimeout(time.Hour),
					limitful.WithExecutionTimeout(time.Hour),
					limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return 1, nil }),
					limitful.WithSampleInterval(time.Hour),
				}
				c := newGrouped(t, cardAndBank(1, 1, options...), limitful.WithClock(clock),
					limitful.WithGlobalConcurrency(2), limitful.WithGracefulShutdownPeriod(grace))
				follow(c.Subscribe(1))
				card, bank := overfill(t, c.For("card")), overfill(t, c.For("bank"))
				shutDown(t, clock, how, c.Close, func() { card(); bank() })
			})
		})
	}
}

// A dynamic controller also starts something for a group it creates and for one
// it evicts.
func TestDynamicControllerLeavesNothing(t *testing.T) {
	sample := func(context.Context, limitful.WorkerSnapshot) (int, error) { return 1, nil }
	policy := func(key string) limitful.GroupConfig {
		bound := limitful.MaxQueued(1)
		switch key {
		case "rate":
			return limitful.ThroughputGroup(1, time.Second, limitful.SlidingWindow(), bound,
				limitful.WithQuota(limitful.ResetQuota(5, time.Second)), limitful.WithQueueWaitTimeout(time.Hour))
		case "adaptive":
			return limitful.ConcurrencyGroup(1, bound, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1)))
		default:
			return limitful.ConcurrencyGroup(1, bound, limitful.WithSample(sample),
				limitful.WithSampleInterval(time.Hour), limitful.WithExecutionTimeout(time.Hour))
		}
	}
	for name, how := range endings {
		t.Run(name, func(t *testing.T) {
			leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
				c, err := limitful.NewDynamicGroupControllerFunc(sameKey, policy, time.Minute, 3,
					limitful.WithClock(clock), limitful.WithGracefulShutdownPeriod(grace))
				if err != nil {
					t.Fatal(err)
				}
				follow(c.Subscribe(1))
				wantNil(t, c.For("gone").Do(t.Context(), nothing))
				clock.Advance(time.Minute)
				var releases []func()
				for _, key := range []string{"slots", "rate", "adaptive"} {
					held := make(chan struct{})
					submit(t.Context(), c.For(key), func(context.Context) error { <-held; return nil })
					synctest.Wait()
					submit(t.Context(), c.For(key), nothing)
					synctest.Wait()
					releases = append(releases, func() { close(held) })
				}
				if got := c.Snapshot(); got.ActiveGroups != 3 || got.EvictedGroups != 1 {
					t.Fatalf("got %+v, want three groups and one evicted", got)
				}
				shutDown(t, clock, how, c.Close, func() {
					for _, release := range releases {
						release()
					}
				})
			})
		})
	}
}

// A shutdown of an accumulator that runs under a controller, compensates and
// still has items outside the queue.
func TestCancelledAccumulatorLeavesNothing(t *testing.T) {
	for name, how := range endings {
		t.Run(name, func(t *testing.T) {
			for kind, build := range map[string]builder{"plain": newPlain, "weighted": newWeighted} {
				t.Run(kind, func(t *testing.T) {
					leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
						gate := newRate(t, 1, limitful.WithClock(clock))
						var compensated atomic.Bool
						held := make(chan struct{})
						batch := func(_ context.Context, items []int) (outcomes, error) {
							<-held
							return timesTen(items), nil
						}
						a := build(t, batch, 1, time.Hour, hooks{
							Compensate: func(context.Context, limitful.Compensation[int, int]) error {
								compensated.Store(true)
								return nil
							},
						}, limitful.WithClock(clock), limitful.WithMaxQueued(1),
							limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1),
							limitful.WithController(gate), limitful.WithMaxConcurrentBatches(2),
							limitful.WithPreAdmissionTimeout(time.Hour), limitful.WithQueueWaitTimeout(time.Hour),
							limitful.WithItemExecutionTimeout(time.Hour), limitful.WithBatchExecutionTimeout(time.Hour),
							limitful.WithGracefulShutdownPeriod(grace))
						follow(a.Subscribe(1))
						// One batch runs, one waits for the controller and fills
						// the queue, and one caller waits outside.
						for item := range 3 {
							go func() { _, _ = a.Submit(t.Context(), item) }()
							synctest.Wait()
						}
						shutDown(t, clock, how, a.Close, func() { close(held) })
						if compensated.Load() != how.late {
							t.Errorf("compensated: %t", compensated.Load())
						}
						gate.Close(limitful.Drain)
					})
				})
			}
		})
	}
}

// PW-013: Close returns once every worker has ended, also during a sample.
func TestClosedPoolLeavesNothing(t *testing.T) {
	leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
		held := make(chan struct{})
		p, err := limitful.NewParallelWorkers(func(context.Context) error { <-held; return nil }, 2,
			limitful.WithClock(clock), limitful.WithSampleInterval(time.Minute),
			limitful.WithSamplerTimeout(time.Hour),
			limitful.WithSample(func(ctx context.Context, _ limitful.WorkerSnapshot) (int, error) {
				<-ctx.Done()
				return 0, ctx.Err()
			}))
		if err != nil {
			t.Fatal(err)
		}
		follow(p.Subscribe(1))
		ran := make(chan error, 1)
		go func() { ran <- p.Run(t.Context()) }()
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Fatalf("%d timers armed, want that of the running sample", n)
		}
		closed := make(chan struct{})
		go func() {
			p.Close()
			close(closed)
		}()
		synctest.Wait()
		close(held)
		<-closed
		wantNil(t, <-ran)
	})
}

// PB-018: a factory closes while a read runs under its refresh timeout and
// another probe waits for its turn.
func TestFactoryClosedWhileReadingLeavesNothing(t *testing.T) {
	leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
		f, err := limitful.NewProbeFactory(limitful.WithClock(clock), limitful.WithMaxConcurrentRefreshes(1))
		if err != nil {
			t.Fatal(err)
		}
		read := func(ctx context.Context) (int, error) {
			<-ctx.Done()
			return 0, ctx.Err()
		}
		for range 2 {
			p, err := limitful.NewProbe(read, time.Second, limitful.WithScheduler(f.Scheduler()))
			if err != nil {
				t.Fatal(err)
			}
			follow(p.Subscribe(1))
		}
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Fatalf("%d timers armed, want the refresh timeout", n)
		}
		f.Close()
	})
}

// RD-015: CancelPending ends a job that runs and one that waits for its retry.
func TestCancelledDeferredQueueLeavesNothing(t *testing.T) {
	leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
		q, got := newDeferred(t, limitful.WithClock(clock), limitful.WithDelay(time.Hour))
		follow(q.Subscribe(1))
		submitDeferred(t, q, alwaysOffline)
		submitDeferred(t, q, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Fatalf("%d timers armed, want that of the retry", n)
		}
		q.Close(limitful.CancelPending)
		for _, e := range got.all() {
			if !errors.Is(e.Err, limitful.ErrCancelled) {
				t.Errorf("got %v", e.Err)
			}
		}
		if len(got.all()) != 2 {
			t.Errorf("%d outcomes, want 2", len(got.all()))
		}
	})
}

// LC-007: controllers on an in-memory provider, one of them waiting for the
// shared rate, and then the provider and its second instance.
func TestInMemorySynchronizationLeavesNothing(t *testing.T) {
	leakFree(t, func(t *testing.T, clock *limitfultest.ManualClock) {
		first, err := limitful.NewInMemorySynchronization(limitful.WithClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		second, err := first.Join()
		if err != nil {
			t.Fatal(err)
		}
		follow(first.Subscribe(1))
		follow(second.Subscribe(1))
		rate := newRate(t, 1, limitful.WithClock(clock), limitful.WithMaxQueued(1),
			limitful.WithSynchronization(first.Scope("slots")), limitful.WithQueueWaitTimeout(time.Hour))
		throughput := newThroughput(t, 1, time.Second, limitful.FixedWindow(), limitful.WithClock(clock),
			limitful.WithSynchronization(second.Scope("rate")))
		held := make(chan struct{})
		release := sync.OnceFunc(func() { close(held) })
		for _, c := range []limitful.Controller{rate, throughput} {
			submit(t.Context(), c, func(context.Context) error { <-held; return nil })
			synctest.Wait()
			submit(t.Context(), c, nothing)
			synctest.Wait()
		}
		for _, c := range []interface{ Close(limitful.ShutdownMode) }{rate, throughput} {
			shutDown(t, clock, ending{mode: limitful.CancelPending}, c.Close, release)
		}
		first.Close()
		second.Close()
	})
}
