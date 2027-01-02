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

// starts notes when each job started and what it cost.
type starts struct {
	began time.Time
	mu    sync.Mutex
	at    []time.Duration
	cost  []int
}

func newStarts() *starts { return &starts{began: time.Now()} }

// job returns a job of this cost that returns err at once.
func (s *starts) job(cost int, err error) func(context.Context) error {
	return func(context.Context) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.at = append(s.at, time.Since(s.began))
		s.cost = append(s.cost, cost)
		return err
	}
}

// within returns the cost of the starts from a moment up to another one.
func (s *starts) within(from, to time.Duration) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	sum := 0
	for i, at := range s.at {
		if at >= from && at < to {
			sum += s.cost[i]
		}
	}
	return sum
}

var everyStrategy = map[string]limitful.ThroughputStrategy{
	"fixed window":   limitful.FixedWindow(),
	"sliding window": limitful.SlidingWindow(),
	"token bucket":   limitful.TokenBucket(1),
}

// AC-002, AC-012, AC-018: under every strategy a backlog starts at the nominal
// rate, then at the controller's own number, and after a refusal at the
// nominal rate again. Evaluations fall on the instants at which windows begin.
func TestThroughputOverclocksUpToItsNumber(t *testing.T) {
	for name, strategy := range everyStrategy {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var events recorder
				c := newThroughput(t, 6, time.Second, strategy,
					limitful.WithAdaptive(limitful.DefaultOverclockPolicy(4)),
					limitful.WithClassify(refusedIsThrottled), limitful.WithObserver(events.observe))
				defer c.Close(limitful.CancelPending)
				want := limitful.CapacitySnapshot{Nominal: 4, Effective: 4, Minimum: 1, Maximum: 6}
				if got := c.Snapshot().CapacitySnapshot; got != want {
					t.Errorf("at first: %+v", got)
				}
				s := newStarts()
				var refuse atomic.Bool
				for range 300 {
					submit(t.Context(), c, func(ctx context.Context) error {
						var err error
						if refuse.CompareAndSwap(true, false) {
							err = errRefused
						}
						return s.job(1, err)(ctx)
					})
				}
				passEvaluations(sustained - evaluation/2)
				if got := s.within(5*time.Second, 6*time.Second); got != 4 {
					t.Errorf("%d starts per second before the demand was sustained, want 4", got)
				}
				passEvaluations(5 * evaluation)
				want.Effective, want.Reason = 6, "sustained-demand"
				if got := c.Snapshot().CapacitySnapshot; got != want {
					t.Errorf("overclocked: %+v", got)
				}
				if got := s.within(12*time.Second, 13*time.Second); got != 6 {
					t.Errorf("%d starts per second while overclocked, want 6", got)
				}
				refuse.Store(true)
				passEvaluations(5 * evaluation)
				want.Effective, want.Reason = 4, "throttled"
				if got := c.Snapshot().CapacitySnapshot; got != want {
					t.Errorf("after a refusal: %+v", got)
				}
				if got := s.within(18*time.Second, 19*time.Second); got != 4 {
					t.Errorf("%d starts per second after a refusal, want 4", got)
				}
				if got := len(events.of(limitful.CapacityChanged)); got != 2 {
					t.Errorf("%d changes were announced, want 2", got)
				}
			})
		})
	}
}

// AC-026: an overclock adds no credits to a quota.
func TestThroughputOverclockMintsNoQuota(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 6, time.Second, limitful.SlidingWindow(),
			limitful.WithAdaptive(limitful.DefaultOverclockPolicy(4)), limitful.WithQuota(limitful.ManualQuota(50)))
		defer c.Close(limitful.CancelPending)
		s := newStarts()
		for range 100 {
			submit(t.Context(), c, s.job(1, nil))
		}
		passEvaluations(sustained)
		if got := c.Snapshot().Effective; got != 6 {
			t.Fatalf("not overclocked: %d", got)
		}
		passEvaluations(20 * evaluation)
		if got := s.within(0, time.Hour); got != 50 {
			t.Errorf("%d starts from a quota of 50", got)
		}
		// Work is waiting, but for the quota and not for the rate.
		if got := c.Snapshot(); got.Effective != 4 || got.Reason != "demand-fell" {
			t.Errorf("without quota: %+v", got)
		}
	})
}

// lowered returns a policy that lowers any limit to one.
func lowered() limitful.AdaptiveOption { return askFor(1) }

// A job that costs more than a lowered limit gets a window of its own. It must
// not hold up the queue until the limit rises, which may be never.
func TestThroughputCostAboveALoweredLimit(t *testing.T) {
	for name, strategy := range map[string]limitful.ThroughputStrategy{
		"fixed window": limitful.FixedWindow(), "sliding window": limitful.SlidingWindow(),
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newThroughput(t, 10, time.Second, strategy, lowered())
				defer c.Close(limitful.Drain)
				wantNil(t, c.Do(t.Context(), nothing))
				passEvaluations(evaluation)
				if got := c.Snapshot().Effective; got != 1 {
					t.Fatalf("the limit is %d", got)
				}
				s := newStarts()
				cost := 7
				for range 3 {
					submitWith(t.Context(), c, limitful.JobOptions{Cost: &cost}, s.job(cost, nil))
				}
				synctest.Wait()
				submit(t.Context(), c, s.job(1, nil))
				synctest.Wait()
				if at, ok := c.EstimatedStartAt(limitful.JobOptions{}); !ok || at.At.Sub(s.began) != 4*time.Second {
					t.Errorf("the next job is expected after %v (%v), want 4s", at.At.Sub(s.began), ok)
				}
				passEvaluations(4 * time.Second)
				want := []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}
				if !slices.Equal(s.at, want) {
					t.Errorf("started at %v, want %v", s.at, want)
				}
			})
		})
	}
}

// A deadline is refused only if it is out of reach at the full limit too: the
// policy may raise the limit in time.
func TestThroughputDeadlineProofExpectsTheCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 10, time.Second, limitful.TokenBucket(10), lowered())
		defer c.Close(limitful.CancelPending)
		cost := 10
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: &cost}, nothing))
		passEvaluations(evaluation) // ten credits again, and one per second from now on
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: &cost}, nothing))
		tooEarly := limitful.JobOptions{Cost: &cost, Deadline: time.Now().Add(900 * ms)}
		wantRefusal(t, c.DoWith(t.Context(), tooEarly, mustNotRun(t)), limitful.ErrDeadlineUnreachable, "")
		possible := limitful.JobOptions{Cost: &cost, Deadline: time.Now().Add(time.Second)}
		wantRefusal(t, c.DoWith(t.Context(), possible, mustNotRun(t)), limitful.ErrTimedOut, limitful.QueueWait)
	})
}

// AC-025: a shutdown ends an overclock, and the drain goes on at nominal.
func TestThroughputCloseEndsAnOverclock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 6, time.Second, limitful.SlidingWindow(),
			limitful.WithAdaptive(limitful.DefaultOverclockPolicy(4)), limitful.WithObserver(events.observe))
		s := newStarts()
		for range 80 {
			go func() { wantNil(t, c.Do(t.Context(), s.job(1, nil))) }()
		}
		passEvaluations(sustained + evaluation/2)
		c.Close(limitful.Drain)
		changes := events.of(limitful.CapacityChanged)
		if len(changes) != 2 || changes[1].Current != 4 || changes[1].Reason != "shutdown" {
			t.Errorf("got changes %+v", changes)
		}
		if all, later := s.within(0, time.Hour), s.within(12*time.Second, 13*time.Second); all != 80 || later != 4 {
			t.Errorf("%d jobs ran, %d in one second of the drain, want 80 and 4", all, later)
		}
	})
}

// The end of the overclock is announced on the goroutine of Close. An observer
// that leaves there through runtime.Goexit does not stop the shutdown.
func TestThroughputCloseSurvivesAnObserverOfTheOverclock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 6, time.Second, limitful.SlidingWindow(),
			limitful.WithAdaptive(limitful.DefaultOverclockPolicy(4)), limitful.WithObserver(func(e limitful.Event) {
				if e.Kind == limitful.CapacityChanged && e.Reason == "shutdown" {
					runtime.Goexit()
				}
			}))
		for range 80 {
			go func() { wantNil(t, c.Do(t.Context(), nothing)) }()
		}
		passEvaluations(sustained + evaluation/2)
		returned := false
		go func() {
			c.Close(limitful.Drain)
			returned = true
		}()
		<-c.Done()
		synctest.Wait()
		if returned {
			t.Error("the observer did not leave on the goroutine of Close")
		}
	})
}

// AC-001, AC-009, D-266: without a policy nothing changes, and with one the
// caller still gets its own outcome.
func TestThroughputPolicyConfiguration(t *testing.T) {
	c := newThroughput(t, 5, time.Second, limitful.SlidingWindow())
	defer c.Close(limitful.Drain)
	if got := c.Warnings(); got != nil {
		t.Errorf("got %v", got)
	}
	want := limitful.CapacitySnapshot{Nominal: 5, Effective: 5, Minimum: 1, Maximum: 5}
	if got := c.Snapshot().CapacitySnapshot; got != want {
		t.Errorf("got %+v", got)
	}
	warned := newThroughput(t, 5, time.Second, limitful.SlidingWindow(),
		limitful.WithAdaptive(limitful.DefaultOverclockPolicy(9)),
		limitful.WithClassify(func(error) limitful.OutcomeClass { panic("broken") }))
	defer warned.Close(limitful.Drain)
	if got := warned.Warnings(); len(got) != 1 || warned.Snapshot().Effective != 5 {
		t.Errorf("got %v and %+v", got, warned.Snapshot())
	}
	err := warned.Do(t.Context(), func(context.Context) error { return errRefused })
	if task, ok := err.(*limitful.TaskError); !ok || task.Err != errRefused {
		t.Errorf("got %v", err)
	}
	for name, options := range map[string][]limitful.ThroughputOption{
		"WithClassify": {limitful.WithClassify(refusedIsThrottled)},
		"WithSafety":   {limitful.WithSafety(func() (bool, bool) { return true, true })},
		"WithAdaptive": {askFor(1), limitful.WithSynchronization(newManualScope())},
	} {
		_, err := limitful.NewThroughputController(5, time.Second, limitful.SlidingWindow(), options...)
		if !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

// AC-011, AC-012: however the limit moves, no interval of one period starts
// more than the controller's number allows, and every job gets its outcome.
func TestThroughputNeverExceedsItsCeilingWhileTheLimitMoves(t *testing.T) {
	for seed := range uint64(40) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 12))
			ceiling := 2 + random.IntN(8)
			per := time.Duration(200+random.IntN(3000)) * ms
			target, left := 1, 3
			c := newThroughput(t, ceiling, per, limitful.SlidingWindow(), limitful.WithClassify(refusedIsThrottled),
				limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
					if left == 0 {
						target, left = random.IntN(ceiling+6)-2, 1+random.IntN(14)
					}
					left--
					return limitful.CapacityProposal{Target: target}
				})))
			s := newStarts()
			jobs := rand.New(rand.NewPCG(seed, 13)) // the policy uses the other one
			const count = 120
			for range count {
				cost := 1 + jobs.IntN(ceiling)
				go func() {
					wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: &cost}, s.job(cost, nil)))
				}()
				passEvaluations(time.Duration(jobs.IntN(400)) * ms)
			}
			c.Close(limitful.Drain)
			if len(s.at) != count {
				t.Errorf("seed %d: %d jobs ran, want %d", seed, len(s.at), count)
			}
			for _, from := range s.at {
				if got := s.within(from, from+per); got > ceiling {
					t.Errorf("seed %d: %d credits within %v from %v, over a ceiling of %d", seed, got, per, from, ceiling)
				}
			}
		})
	}
}

// A raise starts the queued jobs at that instant and not at the next evaluation.
func TestThroughputRaiseStartsQueuedJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var target atomic.Int64
		target.Store(1)
		c := newThroughput(t, 3, time.Hour, limitful.FixedWindow(), limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(
			func(limitful.Observation) limitful.CapacityProposal {
				return limitful.CapacityProposal{Target: int(target.Load())}
			})))
		defer c.Close(limitful.CancelPending)
		s := newStarts()
		wantNil(t, c.Do(t.Context(), nothing))
		passEvaluations(evaluation + evaluation/2) // the limit is 1, and the window is spent
		target.Store(3)
		for range 2 {
			submit(t.Context(), c, s.job(1, nil))
		}
		passEvaluations(sustained)
		raised := sustained + evaluation
		if !slices.Equal(s.at, []time.Duration{raised, raised}) {
			t.Errorf("started at %v, want both at %v", s.at, raised)
		}
	})
}

// An evaluation may start the jobs that are due at its instant and so call the
// observer. One that leaves there through runtime.Goexit ends neither the
// adaptation nor its timer.
func TestThroughputObserverThatLeavesAnEvaluation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		var spent, asked atomic.Int32
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow(), limitful.WithClock(clock),
			limitful.WithObserver(func(e limitful.Event) {
				if e.Kind == limitful.CreditsSpent && spent.Add(1) == 2 {
					runtime.Goexit()
				}
			}),
			limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
				asked.Add(1)
				return limitful.CapacityProposal{Target: o.Nominal}
			})))
		wantNil(t, c.Do(t.Context(), nothing)) // arms the evaluation and spends the window
		second := submit(t.Context(), c, nothing)
		synctest.Wait()
		left := make(chan struct{})
		go func() { defer close(left); clock.Advance(evaluation) }()
		<-left
		wantNil(t, <-second)
		if got := asked.Load(); got != 0 {
			t.Fatalf("the observer left too late: the policy was asked %d times", got)
		}
		clock.Advance(evaluation)
		synctest.Wait()
		if got := asked.Load(); got == 0 {
			t.Errorf("the policy is never asked again; %d timers are armed", clock.Pending())
		}
		c.Close(limitful.Drain)
		if got := clock.Pending(); got != 0 {
			t.Errorf("%d timers are left", got)
		}
	})
}
