package opentelemetry_test

import (
	"context"
	"errors"
	"maps"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// waits counts the ended wait spans by their attributes, and fails the test if
// one is still open.
func (s *telemetry) waits() map[string]int {
	s.t.Helper()
	started, ended := s.spans.Started(), s.spans.Ended()
	if len(started) != len(ended) {
		s.t.Errorf("%d of %d spans were left open", len(started)-len(ended), len(started))
	}
	found := map[string]int{}
	for _, span := range ended {
		found[attributesOf(span)]++
	}
	return found
}

func wantCounts(t *testing.T, what string, got, want map[string]int) {
	t.Helper()
	if !maps.Equal(got, want) {
		t.Errorf("%s: got %v, want %v", what, got, want)
	}
}

// OB-001, OB-008: whatever ends a job of a real controller, its span ends and it
// is counted once, including every job that never ran.
func TestEveryEndingOfARealJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("checkout")
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithObserver(o.Observe))
		var all sync.WaitGroup
		do := func(ctx context.Context, fn func(context.Context) error) {
			all.Go(func() { _ = o.Do(ctx, c, fn) })
			synctest.Wait()
		}
		running, leave := context.WithCancel(t.Context())
		queued, cancel := context.WithCancel(t.Context())
		do(running, func(context.Context) error { time.Sleep(10 * time.Second); return nil })
		do(queued, nothing)
		do(t.Context(), nothing) // the queue is full
		cancel()
		leave()
		time.Sleep(11 * time.Second)
		do(t.Context(), func(context.Context) error { runtime.Goexit(); return nil })
		do(t.Context(), func(context.Context) error { panic("boom") })
		do(t.Context(), func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		do(t.Context(), nothing) // queued when the controller closes
		c.Close(limitful.CancelPending)
		do(t.Context(), nothing)
		all.Wait()

		wantCounts(t, "spans", sdk.waits(), map[string]int{
			"component=checkout":                                    4,
			"component=checkout,outcome=cancelled":                  2,
			"component=checkout,outcome=rejected,reason=queue_full": 1,
			"component=checkout,outcome=rejected,reason=closed":     1,
		})
		wantCounts(t, "finished", sdk.counts("limitful.jobs.finished"), map[string]int{
			"component=checkout,outcome=cancelled": 4,
			"component=checkout,outcome=failed":    1,
			"component=checkout,outcome=panicked":  1,
		})
		wantCounts(t, "rejected", sdk.counts("limitful.jobs.rejected"), map[string]int{
			"component=checkout,reason=queue_full": 1,
			"component=checkout,reason=closed":     1,
		})
		wantCounts(t, "running times", sdk.counts("limitful.job"), map[string]int{"component=checkout": 4})
		wantCounts(t, "waits", sdk.counts("limitful.queue_wait"), map[string]int{"component=checkout": 4})
	})
}

// OB-008: both timeouts are counted. Only the one at work has a running time.
func TestTimeoutsOfARealJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("checkout")
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithObserver(o.Observe),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithExecutionTimeout(3*time.Second))
		var all sync.WaitGroup
		all.Go(func() {
			_ = o.Do(t.Context(), c, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() })
		})
		synctest.Wait()
		all.Go(func() { _ = o.Do(t.Context(), c, nothing) })
		all.Wait()
		c.Close(limitful.Drain)

		wantCounts(t, "spans", sdk.waits(), map[string]int{
			"component=checkout":                   1,
			"component=checkout,outcome=timed_out": 1,
		})
		wantCounts(t, "finished", sdk.counts("limitful.jobs.finished"), map[string]int{"component=checkout,outcome=timed_out": 2})
		if got := sdk.seconds("limitful.job"); !maps.Equal(got, map[string]float64{"component=checkout": 3}) {
			t.Errorf("running time: got %v", got)
		}
	})
}

// Nested gates are how a global limit and a tenant's are combined. A job that
// ran and then returned the inner gate's refusal as it is did run.
func TestRefusalByANestedControllerKeepsTheRunningTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("checkout")
		outer, inner := newRate(t, 1, limitful.WithObserver(o.Observe)), newRate(t, 1)
		inner.Close(limitful.Drain)
		err := o.Do(t.Context(), outer, func(ctx context.Context) error {
			time.Sleep(5 * time.Second)
			return inner.Do(ctx, nothing)
		})
		if !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("got %v", err)
		}
		outer.Close(limitful.Drain)
		wantCounts(t, "finished", sdk.counts("limitful.jobs.finished"), map[string]int{"component=checkout,outcome=failed": 1})
		if got := sdk.seconds("limitful.job"); !maps.Equal(got, map[string]float64{"component=checkout": 5}) {
			t.Errorf("running time: got %v", got)
		}
	})
}
