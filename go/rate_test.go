package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// RC-001: at most N jobs run at once.
// RC-005: a finished job's slot goes to the next queued job.
func TestConcurrencyIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 3)
		defer c.Close(limitful.Drain)
		var m meter
		release := make(chan struct{})
		var outcomes []<-chan error
		for range 10 {
			outcomes = append(outcomes, submit(t.Context(), c, func(context.Context) error {
				m.during(func() { <-release })
				return nil
			}))
		}
		for finished := range 10 {
			synctest.Wait()
			if running, _, _ := m.read(); running != min(3, 10-finished) {
				t.Errorf("%d running after %d finished", running, finished)
			}
			release <- struct{}{}
		}
		for _, outcome := range outcomes {
			wantNil(t, <-outcome)
		}
		if _, peak, runs := m.read(); peak != 3 || runs != 10 {
			t.Errorf("peak %d, runs %d", peak, runs)
		}
	})
}

// RC-002: a burst of 1,000 jobs completes without a per-second cap.
// RC-010: nothing spaces the starts.
func TestBurstCompletesWithoutTimePassing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 7)
		defer c.Close(limitful.Drain)
		var m meter
		start := time.Now()
		var outcomes []<-chan error
		for range 1000 {
			outcomes = append(outcomes, submit(t.Context(), c, func(context.Context) error {
				m.during(runtime.Gosched)
				return nil
			}))
		}
		for _, outcome := range outcomes {
			wantNil(t, <-outcome)
		}
		if _, peak, runs := m.read(); peak > 7 || runs != 1000 {
			t.Errorf("peak %d, runs %d", peak, runs)
		}
		if spent := time.Since(start); spent != 0 {
			t.Errorf("the burst waited %v for a clock", spent)
		}
	})
}

// RC-006: a failure reaches its own caller, as a TaskError around the cause.
// RC-007: the queue and the other jobs go on.
// RC-009: a failed job is not run again.
func TestFailureIsIsolated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		declined := errors.New("declined")
		attempts := 0
		first := hold(t.Context(), c)
		failing := submit(t.Context(), c, func(context.Context) error {
			attempts++
			return declined
		})
		synctest.Wait()
		sibling := submit(t.Context(), c, nothing)
		synctest.Wait()
		first.finish(nil)
		wantNil(t, <-first.outcome)
		err := <-failing
		if task, ok := err.(*limitful.TaskError); !ok || task.Err != declined {
			t.Errorf("got %T %v", err, err)
		}
		wantNil(t, <-sibling)
		if attempts != 1 {
			t.Errorf("%d attempts", attempts)
		}
	})
}

// RC-007: neither a panic nor runtime.Goexit takes a slot away.
func TestJobThatNeverReturnsSettles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)

		err := c.Do(t.Context(), func(context.Context) error { panic("boom") })
		task, ok := err.(*limitful.TaskError)
		if !ok {
			t.Fatalf("panic: got %T %v", err, err)
		}
		if p, ok := task.Err.(*limitful.PanicError); !ok || p.Value != "boom" || len(p.Stack) == 0 {
			t.Errorf("panic: got %v", task.Err)
		}

		err = c.Do(t.Context(), func(context.Context) error { runtime.Goexit(); return nil })
		if _, ok := err.(*limitful.TaskError); !ok || !strings.Contains(err.Error(), "Goexit") {
			t.Errorf("goexit: got %T %v", err, err)
		}

		wantNil(t, c.Do(t.Context(), nothing))
		if n := c.Snapshot().InFlight; n != 0 {
			t.Errorf("%d in flight", n)
		}
	})
}

// RC-008: a failure is announced, once, before its caller hears about it.
func TestFailureIsAnnounced(t *testing.T) {
	var events recorder
	c := newRate(t, 1, limitful.WithObserver(events.observe))
	defer c.Close(limitful.Drain)
	declined := errors.New("declined")
	err := c.Do(t.Context(), func(context.Context) error { return declined })
	completed := events.of(limitful.ItemComplete)
	if len(completed) != 1 || completed[0].Err != err || !errors.Is(completed[0].Err, declined) {
		t.Errorf("got %+v, want the caller's error %v", completed, err)
	}
}

// RC-011, OB-004: a snapshot agrees with what is running, queued and waiting.
func TestSnapshotCountsEveryStage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2, limitful.WithMaxQueued(3),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(5))
		defer c.Close(limitful.CancelPending)
		release := make(chan struct{})
		for range 9 {
			submit(t.Context(), c, func(context.Context) error { <-release; return nil })
		}
		synctest.Wait()
		got := c.Snapshot()
		want := limitful.RateSnapshot{
			QueueSnapshot: limitful.QueueSnapshot{InFlight: 2, Queued: 3, Waiting: 4, QueuedCost: 3},
			WorkerSnapshot: limitful.WorkerSnapshot{
				CapacitySnapshot: limitful.CapacitySnapshot{Nominal: 2, Effective: 2, Minimum: 1, Maximum: 2},
				Workers:          2, DesiredWorkers: 2,
			},
		}
		if got != want {
			t.Errorf("got  %+v\nwant %+v", got, want)
		}
		// OB-005: a snapshot is a value.
		close(release)
		synctest.Wait()
		if got != want {
			t.Error("a held snapshot changed")
		}
		if now := c.Snapshot().QueueSnapshot; now != (limitful.QueueSnapshot{}) {
			t.Errorf("idle: %+v", now)
		}
	})
}

// RC-013: a concurrency of one runs jobs strictly one after another.
func TestConcurrencyOfOneSerializes(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	unguarded := 0 // the race detector proves the serialization
	var outcomes []<-chan error
	for range 200 {
		outcomes = append(outcomes, submit(t.Context(), c, func(context.Context) error {
			unguarded++
			return nil
		}))
	}
	for _, outcome := range outcomes {
		wantNil(t, <-outcome)
	}
	if unguarded != 200 {
		t.Errorf("%d increments", unguarded)
	}
}

// RC-014, QA-016, LC-004: a submission after shutdown began is refused with
// ErrClosed, which is not a cancellation.
func TestSubmittingAfterCloseIsRefused(t *testing.T) {
	for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
		c := newRate(t, 1)
		c.Close(mode)
		err := c.Do(t.Context(), mustNotRun(t))
		wantRefusal(t, err, limitful.ErrClosed, "")
		if errors.Is(err, limitful.ErrCancelled) {
			t.Errorf("%v: %v matches ErrCancelled", mode, err)
		}
	}
}

// RC-015: an invalid setup fails at construction and names the setting.
func TestInvalidConfigurationIsRefused(t *testing.T) {
	sampler := func(context.Context, limitful.WorkerSnapshot) (int, error) { return 1, nil }
	policy := limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
		return limitful.CapacityProposal{}
	})
	for _, test := range []struct {
		name        string
		concurrency int
		options     []limitful.RateOption
		want        string
	}{
		{"zero concurrency", 0, nil, "concurrency: must be positive, got 0"},
		{"negative concurrency", -4, nil, "concurrency: must be positive, got -4"},
		{"bad option", 1, []limitful.RateOption{limitful.WithMaxQueued(0)}, "WithMaxQueued"},
		{"wait without a bound", 1, []limitful.RateOption{limitful.WithOverflow(limitful.Wait)}, "WithMaxWaiting"},
		{"bound without wait", 1, []limitful.RateOption{limitful.WithMaxWaiting(3)}, "WithMaxWaiting"},
		{"bound with unbounded wait", 1, []limitful.RateOption{
			limitful.WithOverflow(limitful.UnboundedWait), limitful.WithMaxWaiting(3),
		}, "WithMaxWaiting"},
		{"pre-admission timeout without wait", 1, []limitful.RateOption{
			limitful.WithPreAdmissionTimeout(time.Second),
		}, "WithPreAdmissionTimeout"},
		{"interval without sampler", 1, []limitful.RateOption{
			limitful.WithSampleInterval(time.Second),
		}, "WithSampleInterval"},
		{"delta without sampler", 1, []limitful.RateOption{limitful.WithMaxScalingDelta(2)}, "WithMaxScalingDelta"},
		{"classify without a policy", 1, []limitful.RateOption{
			limitful.WithClassify(func(error) limitful.OutcomeClass { return limitful.Ignore }),
		}, "WithClassify: needs WithAdaptive"},
		{"safety without a policy", 1, []limitful.RateOption{
			limitful.WithSafety(func() (bool, bool) { return true, true }),
		}, "WithSafety: needs WithAdaptive"},
		{"nominal of zero", 1, []limitful.RateOption{
			limitful.WithAdaptive(limitful.DefaultOverclockPolicy(0)),
		}, "DefaultOverclockPolicy: nominal must be positive, got 0"},
		{"policy on a shared limit", 1, []limitful.RateOption{
			limitful.WithAdaptive(policy), limitful.WithSynchronization(unusedScope{}),
		}, "WithAdaptive: cannot be combined with WithSynchronization"},
		{"synchronization", 1, []limitful.RateOption{
			limitful.WithSynchronization(unusedScope{}),
		}, "WithSynchronization: is not supported yet"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, err := limitful.NewRateController(test.concurrency, test.options...)
			if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.want) {
				t.Errorf("got %v, %v; want an error naming %q", c, err, test.want)
			}
		})
	}
	// The same options are fine together.
	newRate(t, 2, limitful.WithSample(sampler), limitful.WithSampleInterval(time.Second),
		limitful.WithMaxScalingDelta(2)).Close(limitful.Drain)
	newRate(t, 2, limitful.WithOverflow(limitful.UnboundedWait),
		limitful.WithPreAdmissionTimeout(time.Second)).Close(limitful.Drain)
}

type unusedScope struct{}

func (unusedScope) Name() string                        { return "unused" }
func (unusedScope) Capabilities() limitful.Capabilities { return limitful.Capabilities{} }
func (unusedScope) Claim(context.Context, limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	return limitful.ClaimDecision{}, nil
}
func (unusedScope) Release(context.Context, limitful.GrantedClaim) error { return nil }

// A missing function or context is an error, not a panic.
func TestMissingArgumentsAreRefused(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	if err := c.Do(t.Context(), nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil function: %v", err)
	}
	var none context.Context
	if err := c.Do(none, mustNotRun(t)); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil context: %v", err)
	}
}
