package limitful_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// The documented cadence of a policy: once per second, and ten evaluations in
// a row before a raise.
const (
	evaluation = time.Second
	sustained  = 10 * evaluation

	// jobTime is how long a job of these tests takes. No job ends at the
	// instant of an evaluation, when the queue may be empty for a moment.
	jobTime = 370 * time.Millisecond
)

var errRefused = errors.New("refused by the dependency")

func refusedIsThrottled(err error) limitful.OutcomeClass {
	if errors.Is(err, errRefused) {
		return limitful.Throttled
	}
	return limitful.TransientFailure
}

// askFor is a policy that always wants the same limit.
func askFor(target int) limitful.AdaptiveOption {
	return limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
		return limitful.CapacityProposal{Target: target, Reason: "test"}
	}))
}

// pass lets virtual time go on and everything due in it happen.
func passEvaluations(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// saturate keeps c busy until stop: callers submit work, which must take some
// time, over and over. A job that runs at stop still finishes.
func saturate(t *testing.T, c limitful.Controller, callers int, work func(context.Context) error) (stop func()) {
	var stopped atomic.Bool
	var all sync.WaitGroup
	for range callers {
		all.Go(func() {
			for !stopped.Load() {
				if err := c.Do(t.Context(), work); errors.Is(err, limitful.ErrQueueFull) {
					time.Sleep(evaluation / 10)
				}
			}
		})
	}
	return func() { stopped.Store(true); all.Wait() }
}

func takesTime(context.Context) error {
	time.Sleep(jobTime)
	return nil
}

// AC-001, AC-013: the number given to a controller is its limit. Without a
// policy nothing adapts it, whatever the outcomes say, and nothing is armed.
func TestRateDoesNotAdaptWithoutAPolicy(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	var events recorder
	c := newRate(t, 3, limitful.WithClock(clock), limitful.WithObserver(events.observe))
	defer c.Close(limitful.Drain)
	before := c.Snapshot()
	for range 50 {
		if err := c.Do(t.Context(), func(context.Context) error { return errRefused }); !errors.Is(err, errRefused) {
			t.Fatal(err)
		}
	}
	if n := clock.Pending(); n != 0 {
		t.Errorf("%d timers are armed", n)
	}
	clock.Advance(time.Hour)
	if got := c.Snapshot(); got != before || got.Effective != 3 || got.Nominal != 3 || got.Maximum != 3 {
		t.Errorf("got %+v, then %+v", before, got)
	}
	if got := len(events.of(limitful.CapacityChanged)) + len(events.of(limitful.CapacityRejected)); got != 0 {
		t.Errorf("%d events about capacity", got)
	}
	if got := c.Warnings(); len(got) != 0 {
		t.Errorf("got warnings %v", got)
	}
}

// AC-002, AC-012, AC-013: a controller with the overclock policy starts at
// nominal, goes to its own number and not above it, and returns when the
// dependency refuses work.
func TestRateOverclocksUpToItsNumber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 5, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(3)),
			limitful.WithClassify(refusedIsThrottled), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		want := limitful.CapacitySnapshot{Nominal: 3, Effective: 3, Minimum: 1, Maximum: 5}
		if got := c.Snapshot(); got.CapacitySnapshot != want || got.Workers != 3 || got.DesiredWorkers != 3 {
			t.Errorf("at first: %+v", got)
		}

		var m meter
		var refuse atomic.Bool // the next job is refused
		stop := saturate(t, c, 12, func(context.Context) error {
			m.during(func() { time.Sleep(jobTime) })
			if refuse.CompareAndSwap(true, false) {
				return errRefused
			}
			return nil
		})
		defer stop()
		passEvaluations(sustained - evaluation/2)
		if _, peak, _ := m.read(); peak != 3 {
			t.Errorf("%d at once before the demand was sustained", peak)
		}
		passEvaluations(5 * evaluation)
		want.Effective, want.Reason = 5, "sustained-demand"
		if got := c.Snapshot(); got.CapacitySnapshot != want || got.InFlight != 5 {
			t.Errorf("overclocked: %+v", got)
		}
		if _, peak, _ := m.read(); peak != 5 {
			t.Errorf("%d at once while overclocked, want 5", peak)
		}

		refuse.Store(true)
		passEvaluations(2 * evaluation)
		want.Effective, want.Reason = 3, "throttled"
		if got := c.Snapshot(); got.CapacitySnapshot != want || got.InFlight != 3 {
			t.Errorf("after a refusal: %+v", got)
		}
		var moves []int
		for _, e := range events.of(limitful.CapacityChanged) {
			moves = append(moves, e.Previous, e.Current)
		}
		if !slices.Equal(moves, []int{3, 5, 5, 3}) {
			t.Errorf("the limit moved %v", moves)
		}
	})
}

// A raise starts queued jobs at once, without waiting for one to finish.
func TestRateRaiseStartsQueuedJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var target atomic.Int64
		target.Store(1)
		c := newRate(t, 3, limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(
			func(limitful.Observation) limitful.CapacityProposal {
				return limitful.CapacityProposal{Target: int(target.Load())}
			})))
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))
		passEvaluations(evaluation)
		target.Store(3)
		first := hold(t.Context(), c)
		release := make(chan struct{})
		for range 2 {
			submit(t.Context(), c, func(context.Context) error { <-release; return nil })
		}
		synctest.Wait()
		if got := c.Snapshot(); got.InFlight != 1 || got.Queued != 2 {
			t.Errorf("before the raise: %+v", got)
		}
		passEvaluations(sustained)
		if got := c.Snapshot(); got.InFlight != 3 || got.Queued != 0 {
			t.Errorf("after the raise: %+v", got)
		}
		close(release)
		first.finish(nil)
	})
}

// AC-009: whatever a classifier says or does, the caller gets its own outcome
// and the slot comes back.
func TestRateClassificationNeverChangesTheOutcome(t *testing.T) {
	for name, classify := range map[string]func(error) limitful.OutcomeClass{
		"throttled": func(error) limitful.OutcomeClass { return limitful.Throttled },
		"ignore":    func(error) limitful.OutcomeClass { return limitful.Ignore },
		"panic":     func(error) limitful.OutcomeClass { panic("broken") },
		"exit":      func(error) limitful.OutcomeClass { runtime.Goexit(); return limitful.Success },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newRate(t, 1, askFor(1), limitful.WithClassify(classify), limitful.WithExecutionTimeout(time.Minute))
				defer c.Close(limitful.Drain)
				err := c.Do(t.Context(), func(context.Context) error { return errRefused })
				if task, ok := err.(*limitful.TaskError); !ok || task.Err != errRefused {
					t.Errorf("a failure became %v", err)
				}
				err = c.Do(t.Context(), func(context.Context) error { panic("task") })
				if failure, ok := errors.AsType[*limitful.PanicError](err); !ok || failure.Value != "task" {
					t.Errorf("a panic became %v", err)
				}
				err = c.Do(t.Context(), func(work context.Context) error { <-work.Done(); return work.Err() })
				wantRefusal(t, err, limitful.ErrTimedOut, limitful.Execution)
				wantNil(t, c.Do(t.Context(), nothing))
			})
		})
	}
}

// AC-008: the classifier hears of failures and timeouts as the caller does,
// and never of a success or a cancellation.
func TestRateClassifiesWhatTheCallerGets(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var heard []error
		c := newRate(t, 1, askFor(1), limitful.WithExecutionTimeout(time.Minute),
			limitful.WithClassify(func(err error) limitful.OutcomeClass {
				mu.Lock()
				defer mu.Unlock()
				heard = append(heard, err)
				return limitful.Overloaded
			}))
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))

		// The outer timeout is this caller's cancellation, not a timeout of c.
		ctx, cancel := context.WithCancelCause(t.Context())
		job := hold(ctx, c)
		cancel(limitful.ErrTimedOut)
		wantRefusal(t, <-job.outcome, limitful.ErrCancelled, limitful.Executing)
		job.finish(errRefused)
		synctest.Wait()

		_ = c.Do(t.Context(), func(context.Context) error { return errRefused })
		_ = c.Do(t.Context(), func(work context.Context) error { <-work.Done(); return work.Err() })
		if len(heard) != 2 || !errors.Is(heard[0], errRefused) || !errors.Is(heard[1], limitful.ErrTimedOut) {
			t.Errorf("the classifier heard %v", heard)
		}
	})
}

// AC-026: an overclock changes this controller's limit and nothing else. The
// queue keeps its bound, and the limit of a controller behind it holds.
func TestRateOverclockBypassesNoOtherLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		inner := newRate(t, 2)
		defer inner.Close(limitful.Drain)
		outer := newRate(t, 5, limitful.WithMaxQueued(1), limitful.WithAdaptive(limitful.DefaultOverclockPolicy(3)))
		defer outer.Close(limitful.Drain)
		var m meter
		stop := saturate(t, outer, 4, func(ctx context.Context) error {
			return inner.Do(ctx, func(context.Context) error {
				m.during(func() { time.Sleep(jobTime) })
				return nil
			})
		})
		defer stop()
		passEvaluations(sustained + evaluation)
		if got := outer.Snapshot().Effective; got != 5 {
			t.Fatalf("not overclocked: %d", got)
		}
		release := make(chan struct{})
		defer close(release)
		for range 4 {
			submit(t.Context(), outer, func(context.Context) error { <-release; return nil })
		}
		passEvaluations(5 * evaluation)
		if _, peak, _ := m.read(); peak != 2 {
			t.Errorf("%d at once behind the inner limit of 2", peak)
		}
		if got := outer.Snapshot(); got.Queued > 1 || got.InFlight > 5 {
			t.Errorf("got %+v", got)
		}
	})
}

// With a sampler and a policy the lower number holds, whichever it is.
func TestRateSamplerAndPolicyTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var workers, target atomic.Int64
		workers.Store(2)
		target.Store(6)
		c := newRate(t, 8,
			limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return int(workers.Load()), nil }),
			limitful.WithMaxScalingDelta(8),
			limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
				return limitful.CapacityProposal{Target: int(target.Load()), Reason: "policy"}
			})))
		defer c.Close(limitful.Drain)
		release := make(chan struct{})
		for range 10 {
			submit(t.Context(), c, func(context.Context) error { <-release; return nil })
		}
		defer close(release)
		want := func(inFlight, effective int, reason string) {
			t.Helper()
			got := c.Snapshot()
			if got.InFlight != inFlight || got.Effective != effective || got.Workers != effective || got.Reason != reason || got.Maximum != 8 {
				t.Errorf("got %+v, want %d in flight, a limit of %d, %q", got, inFlight, effective, reason)
			}
		}
		passEvaluations(evaluation + evaluation/2)
		inFlight := c.Snapshot().InFlight // jobs that started before the first sample keep their slots
		want(inFlight, 2, "sample")
		workers.Store(8)
		passEvaluations(2 * evaluation)
		want(max(inFlight, 6), 6, "policy")
		target.Store(3)
		passEvaluations(evaluation)
		want(max(inFlight, 6), 3, "policy")
	})
}

// AC-023, AC-025: a policy may read its controller, and a shutdown ends an
// overclock while the queued jobs still run.
func TestRateCloseEndsAnOverclock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c *limitful.RateController
		overclock := limitful.DefaultOverclockPolicy(2)
		c = newRate(t, 4, limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(
			func(o limitful.Observation) limitful.CapacityProposal {
				if s := c.Snapshot(); s.Effective != o.Effective {
					t.Errorf("the policy saw %+v and %+v", o, s)
				}
				return overclock.Propose(o)
			})))
		stop := saturate(t, c, 6, takesTime)
		passEvaluations(5 * evaluation)
		stop()
		c.Close(limitful.Drain)
	})
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 4, limitful.WithObserver(events.observe), limitful.WithAdaptive(limitful.DefaultOverclockPolicy(2)))
		stop := saturate(t, c, 12, takesTime)
		passEvaluations(sustained + evaluation)
		if got := c.Snapshot().Effective; got != 4 {
			t.Fatalf("not overclocked: %d", got)
		}
		go stop()
		var m meter
		for range 4 {
			submit(t.Context(), c, func(context.Context) error {
				m.during(func() { time.Sleep(evaluation) })
				return nil
			})
		}
		synctest.Wait()
		c.Close(limitful.Drain)
		changes := events.of(limitful.CapacityChanged)
		if last := changes[len(changes)-1]; last.Current != 2 || last.Reason != "shutdown" {
			t.Errorf("the last change is %+v", last)
		}
		if _, peak, runs := m.read(); runs != 4 || peak > 2 {
			t.Errorf("%d queued jobs ran, %d at once, want 4 and at most 2", runs, peak)
		}
	})
}

// The end of the overclock is announced on the goroutine of Close. An observer
// that leaves there through runtime.Goexit does not stop the shutdown.
func TestRateCloseSurvivesAnObserverOfTheOverclock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 4, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(2)), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.CapacityChanged && e.Reason == "shutdown" {
				runtime.Goexit()
			}
		}))
		stop := saturate(t, c, 8, takesTime)
		passEvaluations(sustained + evaluation/2)
		returned := false
		go func() {
			c.Close(limitful.Drain)
			returned = true
		}()
		synctest.Wait()
		stop()
		<-c.Done()
		synctest.Wait()
		if returned {
			t.Error("the observer did not leave on the goroutine of Close")
		}
	})
}

// AC-024, AC-025: after a shutdown no timer is left, neither that of an
// overclock nor one from a submission or an evaluation that came too late.
func TestRateAdaptationLeavesNoTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		var blocked atomic.Bool
		release := make(chan struct{})
		c := newRate(t, 2, limitful.WithClock(clock), limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1)),
			limitful.WithSafety(func() (bool, bool) {
				if blocked.Load() {
					<-release
				}
				return true, true
			}))
		first, second := hold(t.Context(), c), make(chan struct{})
		for range 2 {
			submit(t.Context(), c, func(context.Context) error { <-second; return nil })
		}
		synctest.Wait()
		clock.Advance(evaluation)
		first.finish(nil) // the success that an overclock needs
		synctest.Wait()
		clock.Advance(sustained - evaluation)
		if got := c.Snapshot(); got.Effective != 2 || clock.Pending() != 2 {
			t.Errorf("with %d timers: %+v", clock.Pending(), got)
		}
		blocked.Store(true)
		go clock.Advance(evaluation)
		synctest.Wait()
		close(second)
		go c.Close(limitful.Drain)
		synctest.Wait()
		close(release)
		<-c.Done()
		synctest.Wait()
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
		if got := clock.Pending(); got != 0 {
			t.Errorf("%d timers are left", got)
		}
	})
	synctest.Test(t, func(t *testing.T) { // a controller at rest
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		c := newRate(t, 2, limitful.WithClock(clock), askFor(2))
		c.Close(limitful.Drain)
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
		if got := clock.Pending(); got != 0 {
			t.Errorf("%d timers after a late submission", got)
		}
	})
	synctest.Test(t, func(t *testing.T) { // the timer armed between evaluations
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		c := newRate(t, 2, limitful.WithClock(clock), askFor(2))
		wantNil(t, c.Do(t.Context(), nothing))
		if got := clock.Pending(); got != 1 {
			t.Errorf("%d timers while working, want 1", got)
		}
		c.Close(limitful.Drain)
		if got := clock.Pending(); got != 0 {
			t.Errorf("%d timers are left", got)
		}
	})
}

func TestRateWarnings(t *testing.T) {
	c := newRate(t, 100, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(120)))
	defer c.Close(limitful.Drain)
	got := c.Warnings()
	if len(got) != 1 || got[0].Setting != "DefaultOverclockPolicy" {
		t.Fatalf("got %v", got)
	}
	got[0].Setting = "changed"
	if c.Warnings()[0].Setting == "changed" {
		t.Error("a caller changed the controller's warnings")
	}
	if got := c.Snapshot(); got.Effective != 100 || got.Nominal != 100 {
		t.Errorf("got %+v", got)
	}
}

// AC-011, AC-012: however policy and sampler move the limit, and whatever the
// jobs do, no more than N functions run at once and every job gets an outcome.
func TestRateNeverExceedsItsCeilingWhileTheLimitMoves(t *testing.T) {
	for seed := range uint64(40) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 11))
			ceiling := 1 + random.IntN(6)
			var mu sync.Mutex // guards random, which policy and sampler share
			between := func(low, high int) int {
				mu.Lock()
				defer mu.Unlock()
				return low + random.IntN(high-low+1)
			}
			target, left := 1, 3
			seen := map[int]bool{}
			options := []limitful.RateOption{
				limitful.WithMaxQueued(1000), limitful.WithClassify(refusedIsThrottled),
				limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
					if seen[o.Effective] = true; left == 0 { // long enough for a raise now and then
						target, left = between(-2, ceiling+4), between(1, 14)
					}
					left--
					return limitful.CapacityProposal{Target: target}
				})),
			}
			if seed%2 == 1 {
				options = append(options, limitful.WithMaxScalingDelta(3), limitful.WithSample(
					func(context.Context, limitful.WorkerSnapshot) (int, error) { return between(0, ceiling+4), nil }))
			}
			c := newRate(t, ceiling, options...)
			var m meter
			var callers sync.WaitGroup
			const perCaller = 25
			for range 2*ceiling + 2 {
				callers.Go(func() {
					for range perCaller {
						lasts := time.Duration(between(0, 3000)) * time.Millisecond
						ctx, cancel := context.WithCancel(t.Context())
						if between(0, 9) == 0 { // some callers leave their jobs behind
							time.AfterFunc(lasts/2, cancel)
						}
						var outcome error
						if between(0, 3) == 0 {
							outcome = errRefused
						}
						err := c.Do(ctx, func(context.Context) error {
							m.during(func() { time.Sleep(lasts) })
							return outcome
						})
						if err != nil && !errors.Is(err, errRefused) && !errors.Is(err, limitful.ErrCancelled) {
							t.Errorf("seed %d: %v", seed, err)
						}
						cancel()
					}
				})
			}
			callers.Wait()
			c.Close(limitful.Drain)
			running, peak, _ := m.read()
			if running != 0 || peak > ceiling {
				t.Errorf("seed %d: %d at once over a ceiling of %d, %d left", seed, peak, ceiling, running)
			}
			if ceiling > 1 && len(seen) < 2 {
				t.Errorf("seed %d: the limit never moved", seed)
			}
		})
	}
}
