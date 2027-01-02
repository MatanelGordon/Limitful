package limitful

import (
	"context"
	"sync"
	"testing"
	"time"
	"unsafe"
)

// setBack returns t as the process clock would read it if the system clock had
// been set back by whole seconds since the process started: the monotonic
// reading stays, the wall reading is earlier. Package time offers no way to make
// one, so this writes to its documented layout.
func setBack(tb testing.TB, t time.Time, seconds int) time.Time {
	tb.Helper()
	changed := t
	// The seconds of the wall reading begin at bit 30 of the first field.
	*(*uint64)(unsafe.Pointer(&changed)) -= uint64(seconds) << 30
	if wall := t.Round(0).Sub(changed.Round(0)); !changed.Equal(t) || wall != time.Duration(seconds)*time.Second {
		tb.Fatalf("package time has a new layout: %v became %v", t, changed)
	}
	return changed
}

// stillClock reads what the test says and never fires a timer.
type stillClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *stillClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *stillClock) set(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = now
}

func (c *stillClock) AfterFunc(time.Duration, func()) func() bool {
	return func() bool { return true }
}

// JO-013, JO-018: when the system clock is set back, estimates follow it, and a
// deadline without a monotonic reading, as from JSON, is not taken for missed.
func TestTimesFollowASystemClockThatWasSetBack(t *testing.T) {
	const per, hour = time.Second, 3600
	nothing := func(context.Context) error { return nil }
	wantEstimate := func(t *testing.T, c *ThroughputController, want time.Time) {
		t.Helper()
		if got, ok := c.EstimatedStartAt(JobOptions{}); !ok || !got.At.Round(0).Equal(want) {
			t.Errorf("estimated %v (%v), want %v", got.At.Round(0), ok, want)
		}
	}
	// enqueue submits a job that must be taken in, and returns once it was.
	enqueue := func(t *testing.T, c *ThroughputController, queued <-chan struct{}, job JobOptions) {
		t.Helper()
		refused := make(chan error, 1)
		go func() { refused <- c.DoWith(context.Background(), job, nothing) }()
		select {
		case <-queued:
		case err := <-refused:
			t.Errorf("a deadline that can be met: %v", err)
		}
	}
	open := func(t *testing.T, clock Clock, limit int, strategy ThroughputStrategy, options ...ThroughputOption) (*ThroughputController, <-chan struct{}) {
		t.Helper()
		queued := make(chan struct{}, 1)
		options = append(options, WithClock(clock), WithObserver(func(e Event) {
			if e.Kind == EligibilityDelayed {
				queued <- struct{}{}
			}
		}))
		c, err := NewThroughputController(limit, per, strategy, options...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close(CancelPending) })
		if err := c.DoWith(t.Context(), JobOptions{Cost: &limit}, nothing); err != nil {
			t.Fatal(err)
		}
		return c, queued
	}
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(1)} {
		for name, options := range map[string][]ThroughputOption{
			"strategy": nil,
			"smooth":   {WithSmooth(true)},
			"spacing":  {WithMinimumStartSpacing(per)},
			"quota":    {WithQuota(ResetQuota(1, per))},
		} {
			t.Run(strategy.Kind().String()+"/"+name, func(t *testing.T) {
				clock := &stillClock{now: time.Now()}
				c, queued := open(t, clock, 1, strategy, options...)
				now := setBack(t, clock.Now().Add(per/4), hour)
				clock.set(now)
				next := now.Add(per * 3 / 4).Round(0)
				wantEstimate(t, c, next)
				enqueue(t, c, queued, JobOptions{Deadline: next})
				wantEstimate(t, c, next.Add(per))
			})
		}
	}
	t.Run("behind a job that times out", func(t *testing.T) {
		clock := &stillClock{now: time.Now()}
		c, queued := open(t, clock, 2, FixedWindow(), WithQuota(ManualQuota(3)))
		now := setBack(t, clock.Now().Add(per/4), hour)
		clock.set(now)
		cost, expires := 2, now.Add(per).Round(0)
		enqueue(t, c, queued, JobOptions{Cost: &cost, Deadline: expires})
		wantEstimate(t, c, expires)
	})
}
