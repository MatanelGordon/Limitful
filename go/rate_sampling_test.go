package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// script answers each sample with the next step and then keeps the last one.
type script struct {
	steps []func(context.Context) (int, error)
	calls int
	seen  []limitful.WorkerSnapshot
}

func (s *script) sample(ctx context.Context, now limitful.WorkerSnapshot) (int, error) {
	step := s.steps[min(s.calls, len(s.steps)-1)]
	s.calls++
	s.seen = append(s.seen, now)
	return step(ctx)
}

func ask(n int) func(context.Context) (int, error) {
	return func(context.Context) (int, error) { return n, nil }
}

// RC-003: a sample above N is clamped to N, and zero to one. Events and
// snapshots report the clamped number.
// RC-004: a sample below N lowers the number of jobs at once, one per interval.
// OB-007: each interval has its Sample event.
func TestSamplingMovesBetweenOneAndN(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		s := script{steps: []func(context.Context) (int, error){ask(3), ask(0), ask(1), ask(99)}}
		c := newRate(t, 4, limitful.WithSample(s.sample), limitful.WithSampleInterval(time.Minute),
			limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		time.Sleep(time.Hour)
		if s.calls != 0 {
			t.Error("sampled before first use")
		}
		start := time.Now()
		wantNil(t, c.Do(t.Context(), nothing))

		// D-170: the first sample is taken at first use.
		want := []int{3, 2, 1, 2, 3, 4, 4}
		desired := []int{3, 1, 1, 4, 4, 4, 4}
		for i := range want {
			synctest.Wait()
			got := c.Snapshot().WorkerSnapshot
			if got.Effective != want[i] || got.Workers != want[i] || got.DesiredWorkers != desired[i] ||
				got.Nominal != 4 || got.Maximum != 4 || got.Minimum != 1 {
				t.Errorf("sample %d: %+v, want %d", i+1, got, want[i])
			}
			var m meter
			release := make(chan struct{})
			for range 6 {
				submit(t.Context(), c, func(context.Context) error {
					m.during(func() { <-release })
					return nil
				})
			}
			synctest.Wait()
			close(release)
			synctest.Wait()
			if _, peak, _ := m.read(); peak != want[i] {
				t.Errorf("sample %d: %d at once, want %d", i+1, peak, want[i])
			}
			time.Sleep(time.Minute)
		}
		synctest.Wait()
		samples := events.of(limitful.Sample)
		if len(samples) != len(want)+1 {
			t.Fatalf("%d samples", len(samples))
		}
		for i, e := range samples {
			if e.Desired != desired[min(i, len(desired)-1)] {
				t.Errorf("sample %d announced %d", i+1, e.Desired)
			}
			if at := e.OccurredAt.Sub(start); at != time.Duration(i)*time.Minute {
				t.Errorf("sample %d at %v", i+1, at)
			}
		}
		changes := events.of(limitful.WorkerAmountChange)
		if len(changes) != 6 || changes[0].Previous != 4 || changes[0].Current != 3 || changes[0].Desired != 3 {
			t.Errorf("changes %+v", changes)
		}
		if first := s.seen[0]; first.Workers != 4 || first.DesiredWorkers != 4 {
			t.Errorf("the first sample saw %+v", first)
		}
	})
}

// WithMaxScalingDelta bounds one step. A higher limit starts queued jobs at
// once, and a lower one never stops running work.
func TestScalingDelta(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := script{steps: []func(context.Context) (int, error){ask(1), ask(6)}}
		c := newRate(t, 6, limitful.WithSample(s.sample), limitful.WithMaxScalingDelta(5))
		release := make(chan struct{})
		for range 8 {
			submit(t.Context(), c, func(context.Context) error { <-release; return nil })
		}
		synctest.Wait()
		if got := c.Snapshot(); got.Effective != 1 || got.InFlight < 1 {
			t.Errorf("after the first sample: %+v", got)
		}
		time.Sleep(time.Second) // the default interval
		synctest.Wait()
		if got := c.Snapshot(); got.Effective != 6 || got.InFlight != 6 || got.Queued != 2 {
			t.Errorf("after the second sample: %+v", got)
		}
		close(release)
		c.Close(limitful.Drain)
	})
}

// D-183: a sample that fails, panics, exits or is negative keeps the
// current number and is announced.
func TestBadSampleHolds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		broken := errors.New("no metrics")
		s := script{steps: []func(context.Context) (int, error){
			ask(2),
			func(context.Context) (int, error) { return 1, broken },
			func(context.Context) (int, error) { panic("boom") },
			ask(-3),
			func(context.Context) (int, error) { runtime.Goexit(); return 1, nil },
			ask(1),
		}}
		c := newRate(t, 3, limitful.WithSample(s.sample), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))
		for range 5 {
			synctest.Wait()
			if got := c.Snapshot(); got.Effective != 2 || got.DesiredWorkers != 2 {
				t.Errorf("after sample %d: %+v", s.calls, got.WorkerSnapshot)
			}
			time.Sleep(time.Second)
		}
		synctest.Wait()
		if got := c.Snapshot().Effective; got != 1 {
			t.Errorf("sampling stopped at %d", got)
		}
		failed := events.of(limitful.Failed)
		if len(failed) != 4 || !errors.Is(failed[0].Err, broken) ||
			!errors.Is(failed[2].Err, limitful.ErrContractViolation) {
			t.Fatalf("announced %+v", failed)
		}
		if _, ok := errors.AsType[*limitful.PanicError](failed[1].Err); !ok {
			t.Errorf("panic announced as %v", failed[1].Err)
		}
	})
}

// D-183: a sample is cancelled after one interval, its late answer is ignored,
// and no other sample starts while it runs.
func TestSlowSampleTimesOutAndNeverOverlaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		var m meter
		var cause error
		release := make(chan struct{})
		c := newRate(t, 3, limitful.WithObserver(events.observe),
			limitful.WithSample(func(ctx context.Context, _ limitful.WorkerSnapshot) (int, error) {
				m.during(func() { <-release })
				cause = context.Cause(ctx)
				return 1, nil
			}))
		wantNil(t, c.Do(t.Context(), nothing))
		time.Sleep(10*time.Second + time.Second/2)
		if _, peak, runs := m.read(); peak != 1 || runs != 1 {
			t.Errorf("peak %d, runs %d", peak, runs)
		}
		if failed := events.of(limitful.Failed); len(failed) != 1 || !errors.Is(failed[0].Err, limitful.ErrTimedOut) {
			t.Errorf("announced %+v", failed)
		}
		close(release)
		synctest.Wait()
		if cause != limitful.ErrTimedOut {
			t.Errorf("the slow sample saw cause %v", cause)
		}
		if got := c.Snapshot().Effective; got != 3 {
			t.Errorf("a late answer moved the limit to %d", got)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if _, _, runs := m.read(); runs != 2 {
			t.Errorf("sampling did not resume: %d runs", runs)
		}
		c.Close(limitful.Drain)
	})
}

// Close cancels a running sample, waits for it, and ends the sampling.
func TestCloseStopsSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		stopped := false
		calls := 0
		c := newRate(t, 3, limitful.WithObserver(events.observe),
			limitful.WithSample(func(ctx context.Context, _ limitful.WorkerSnapshot) (int, error) {
				calls++
				<-ctx.Done()
				stopped = true
				return 0, ctx.Err()
			}))
		wantNil(t, c.Do(t.Context(), nothing))
		synctest.Wait()
		c.Close(limitful.Drain)
		if !stopped {
			t.Error("Close left a sampler running")
		}
		time.Sleep(time.Hour)
		if calls != 1 || len(events.of(limitful.Failed)) != 0 {
			t.Errorf("%d samples, failures %+v", calls, events.of(limitful.Failed))
		}
	})
}
