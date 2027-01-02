package limitful_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// PW-001, PW-002, PW-015, OB-007: the first sample runs at once, later ones at
// each interval, and each moves the count by one toward the sampled value.
func TestCountMovesTowardTheSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 4, 8, limitful.WithSampleInterval(5*time.Second))
		p.run()
		p.wantWorkers(2)
		p.advance(5*time.Second - 1)
		p.wantWorkers(2)
		p.advance(1)
		p.wantWorkers(3)
		p.advance(5 * time.Second)
		p.wantWorkers(4)
		p.advance(5 * time.Second)
		p.wantWorkers(4)
		for i, e := range p.eventsOf(limitful.Sample) {
			if want := time.Unix(1_000+int64(5*i), 0); !e.OccurredAt.Equal(want) || e.Desired != 4 {
				t.Errorf("sample %d: %+v", i, e)
			}
		}
		if n := p.samples.Load(); n != 4 {
			t.Errorf("%d samples, want 4", n)
		}
		_ = p.stop()
		if p.clock.Pending() != 0 {
			t.Errorf("%d timers left", p.clock.Pending())
		}
	})
}

// PW-027: deferred startup sampling waits one full interval.
func TestDeferredStartupSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 4, 8, limitful.WithStartupSampling(limitful.SamplingDeferred))
		p.run()
		p.advance(time.Second - 1)
		if n := p.samples.Load(); n != 0 {
			t.Errorf("%d samples before the first interval", n)
		}
		p.wantWorkers(1)
		p.advance(1)
		p.wantWorkers(2)
		_ = p.stop()
	})
}

// PW-030: without an explicit interval, samples are one second apart.
func TestDefaultSampleInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, samples := time.Now(), []time.Duration(nil)
		w, err := limitful.NewParallelWorkers(
			func(ctx context.Context) error { <-ctx.Done(); return nil }, 2,
			limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
				samples = append(samples, time.Since(start))
				return 1, nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3500*time.Millisecond)
		defer cancel()
		if err := w.Run(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Run returned %v", err)
		}
		if want := []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}; !slices.Equal(samples, want) {
			t.Errorf("sampled at %v, want %v", samples, want)
		}
	})
}

// PW-003, PW-012: one sample adds or retires at most the scaling delta, and the
// count events follow each other without a gap, whichever worker ends first.
func TestScalingDeltaBoundsOneSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 9, 9, limitful.WithMaxScalingDelta(3))
		p.run()
		p.wantWorkers(4)
		p.advance(time.Second)
		p.wantWorkers(7)
		p.advance(time.Second)
		p.wantWorkers(9)
		p.desired.Store(2)
		for _, want := range []int{6, 3, 2} {
			p.advance(time.Second)
			p.releaseAll()
			p.wantWorkers(want)
		}
		_ = p.stop()
		count := 0
		for _, e := range p.eventsOf(limitful.WorkerAmountChange) {
			if e.Previous != count {
				t.Errorf("change from %d follows a count of %d", e.Previous, count)
			}
			count = e.Current
		}
		if count != 0 {
			t.Errorf("last reported count is %d", count)
		}
	})
}

// PW-004, PW-005, PW-016: a retiring worker finishes its current invocation,
// uncancelled, and starts no other. Ticks are skipped until it is gone.
func TestRetiringWorkerFinishesItsInvocation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 2)
		p.run()
		p.desired.Store(1)
		p.advance(time.Second)
		if s := p.pool.Snapshot(); s.Workers != 2 || s.DesiredWorkers != 1 {
			t.Errorf("while retiring: %+v", s)
		}
		p.advance(1500 * time.Millisecond)
		if n := p.samples.Load(); n != 2 {
			t.Errorf("%d samples, want none during the resize", n)
		}
		for _, ctx := range p.ctxs {
			if ctx.Err() != nil {
				t.Error("an invocation was cancelled by scaling down")
			}
		}
		p.releaseAll()
		p.wantWorkers(1)
		if n := p.invocations(); n != 3 {
			t.Errorf("%d invocations, want 2 and one more from the surviving worker", n)
		}
		p.advance(500*time.Millisecond - 1)
		if n := p.samples.Load(); n != 2 {
			t.Errorf("%d samples: a skipped tick was caught up", n)
		}
		p.advance(1)
		if n := p.samples.Load(); n != 3 {
			t.Errorf("%d samples, want one at the next regular tick", n)
		}
		_ = p.stop()
	})
}

// PW-006: capacity comes back as a fresh worker, never as a dead one.
func TestDeadWorkersStayDead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 2)
		p.run()
		for _, desired := range []int{1, 2, 1, 2} {
			p.desired.Store(int64(desired))
			p.advance(time.Second)
			p.releaseAll()
			p.wantWorkers(desired)
		}
		_ = p.stop()

		dead, starts := map[string]bool{}, 0
		for _, e := range p.eventsOf(limitful.WorkerStart, limitful.WorkerComplete, limitful.WorkerStop) {
			if e.WorkerID == "" || dead[e.WorkerID] {
				t.Errorf("%v from worker %q after it stopped", e.Kind, e.WorkerID)
			}
			switch e.Kind {
			case limitful.WorkerStart:
				starts++
			case limitful.WorkerStop:
				dead[e.WorkerID] = true
			}
		}
		if starts != 4 || len(dead) != 4 {
			t.Errorf("%d starts and %d stops, want 4 of each", starts, len(dead))
		}
	})
}

// PW-007: the sampler sees the pool as it is now.
func TestSamplerReceivesLiveMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen []limitful.WorkerSnapshot
		p := newPoolTest(t, nil, 5, limitful.WithMinWorkers(2),
			limitful.WithSample(func(_ context.Context, now limitful.WorkerSnapshot) (int, error) {
				seen = append(seen, now)
				return now.Workers + 1, nil
			}))
		p.run()
		p.advance(time.Second)
		bounds := limitful.CapacitySnapshot{Nominal: 5, Effective: 5, Minimum: 2, Maximum: 5}
		want := []limitful.WorkerSnapshot{
			{CapacitySnapshot: bounds, Workers: 2, DesiredWorkers: 2},
			{CapacitySnapshot: bounds, Workers: 3, DesiredWorkers: 3},
		}
		if !slices.Equal(seen, want) {
			t.Errorf("sampler saw %+v", seen)
		}
		_ = p.stop()
	})
}

// PW-008, PW-009, PW-028: samples are clamped to the bounds. The ceiling of a
// directly used pool is maxWorkers, and the default minimum is one.
func TestSamplesAreClamped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 1_000, 3, limitful.WithMaxScalingDelta(math.MaxInt))
		p.run()
		p.wantWorkers(3)
		p.desired.Store(0)
		p.advance(time.Second)
		p.releaseAll()
		p.wantWorkers(1)
		if s := p.pool.Snapshot(); s.DesiredWorkers != 1 {
			t.Errorf("desired %d, want 1", s.DesiredWorkers)
		}
		if e := p.eventsOf(limitful.Sample); len(e) != 2 || e[0].Desired != 3 || e[1].Desired != 1 {
			t.Errorf("sample events %+v, want the clamped numbers 3 and 1", e)
		}
		_ = p.stop()
	})
}

// PW-032, PW-033, PW-034, PW-035: a bad sample is reported and holds the
// count; the next valid one moves it again.
func TestBadSamplesHoldTheCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broken, late, calls := errors.New("no metrics"), make(chan struct{}), 0
		p := newPoolTest(t, nil, 8, limitful.WithMinWorkers(2), limitful.WithMaxScalingDelta(8),
			limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
				switch calls++; calls {
				case 2:
					return -1, nil
				case 3:
					return 8, broken
				case 4:
					panic("boom")
				case 5:
					<-late // ignores its context
					return 8, nil
				}
				return 4, nil
			}))
		p.run()
		p.wantWorkers(4)
		for range 4 {
			p.advance(time.Second)
		}
		if calls != 5 {
			t.Fatalf("%d samples", calls)
		}
		failures := func() []limitful.Event { return p.eventsOf(limitful.Failed) }
		if n := len(failures()); n != 3 {
			t.Fatalf("%d failures before the timeout: %+v", n, failures())
		}
		p.advance(time.Second) // the default timeout is the interval
		got := failures()
		if len(got) != 4 || !errors.Is(got[0].Err, limitful.ErrContractViolation) || !errors.Is(got[1].Err, broken) ||
			!strings.Contains(got[2].Err.Error(), "boom") || !errors.Is(got[3].Err, limitful.ErrTimedOut) {
			t.Fatalf("failures %+v", got)
		}
		for _, e := range got {
			if e.Reason != "sampler" || e.WorkerID != "" {
				t.Errorf("failure does not name the sampler: %+v", e)
			}
		}
		p.advance(time.Second)
		p.advance(time.Second)
		if calls != 5 || len(failures()) != 4 {
			t.Errorf("%d samples: one overlapped the abandoned call", calls)
		}
		if s := p.pool.Snapshot(); s.Workers != 4 || s.DesiredWorkers != 4 {
			t.Errorf("count moved: %+v", s)
		}
		close(late)
		synctest.Wait()
		p.wantWorkers(4)
		p.advance(time.Second)
		if calls != 6 {
			t.Errorf("%d samples, want sampling to resume", calls)
		}
		_ = p.stop()
	})
}

// PW-034: an explicit sampler timeout replaces the interval.
func TestSamplerTimeoutOption(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, nil, 2, limitful.WithSamplerTimeout(200*time.Millisecond),
			limitful.WithSample(func(ctx context.Context, _ limitful.WorkerSnapshot) (int, error) {
				<-ctx.Done()
				return 2, nil
			}))
		p.run()
		p.advance(200 * time.Millisecond)
		if failures := p.eventsOf(limitful.Failed); len(failures) != 1 || !errors.Is(failures[0].Err, limitful.ErrTimedOut) {
			t.Errorf("failures %+v", failures)
		}
		p.wantWorkers(1)
		_ = p.stop()
	})
}

// PW-008, PW-013, OB-002: under constant resizing, with nobody observing, the
// invocations stay within the maximum and none outlives Run.
func TestResizingUnderLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const maximum = 6
		var running, peak, calls atomic.Int64
		target := 0
		w, err := limitful.NewParallelWorkers(func(context.Context) error {
			n := running.Add(1)
			defer running.Add(-1)
			for p := peak.Load(); n > p && !peak.CompareAndSwap(p, n); p = peak.Load() {
			}
			time.Sleep(time.Duration(calls.Add(1)%7+1) * time.Millisecond)
			return nil
		}, maximum, limitful.WithSampleInterval(5*time.Millisecond), limitful.WithMaxScalingDelta(3),
			limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
				target = (target + 5) % 11
				return target, nil
			}))
		if err != nil {
			t.Fatal(err)
		}
		time.AfterFunc(2*time.Second, w.Close)
		if err := w.Run(t.Context()); err != nil {
			t.Errorf("Run returned %v", err)
		}
		if running.Load() != 0 || peak.Load() != maximum {
			t.Errorf("%d still running, peak %d, want %d", running.Load(), peak.Load(), maximum)
		}
	})
}
