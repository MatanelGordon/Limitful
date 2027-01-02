package opentelemetry_test

import (
	"context"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// An accumulator's items are counted like jobs. Those of a batch that its
// controller refused have failed, but they never ran: the time they spent
// queued is not a running time.
func TestAccumulatorItems(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("batches")
		c := newRate(t, 1, limitful.WithMaxQueued(1))
		a, err := limitful.NewAsyncAccumulator(func(_ context.Context, items []string) ([]limitful.Outcome[int], error) {
			time.Sleep(5 * time.Second)
			switch items[0] {
			case "panic":
				panic("boom")
			case "fail":
				return nil, errDisk
			}
			return make([]limitful.Outcome[int], len(items)), nil
		}, 1, time.Minute, limitful.WithController(c), limitful.WithMaxConcurrentBatches(4), limitful.WithObserver(o.Observe))
		if err != nil {
			t.Fatal(err)
		}
		observeQueue(t, o, func() limitful.QueueSnapshot { return a.Snapshot().QueueSnapshot })
		enqueue := func(item string) {
			_, _ = a.Enqueue(t.Context(), item)
			synctest.Wait()
		}
		enqueue("panic")
		enqueue("fail")
		enqueue("refused by the full queue of the controller")
		if got := sdk.depth("batches"); got["in_flight"] != 1 || got["queued"] != 1 {
			t.Errorf("got %v", got)
		}
		time.Sleep(10 * time.Second)
		enqueue("fine")
		a.Close(limitful.Drain)
		enqueue("after close")
		c.Close(limitful.Drain)

		wantCounts(t, "finished", sdk.counts("limitful.jobs.finished"), map[string]int{
			"component=batches,outcome=panicked":  1,
			"component=batches,outcome=failed":    2,
			"component=batches,outcome=succeeded": 1,
		})
		wantCounts(t, "rejected", sdk.counts("limitful.jobs.rejected"), map[string]int{"component=batches,reason=closed": 1})
		wantCounts(t, "running times", sdk.counts("limitful.job"), map[string]int{"component=batches": 3})
		if got := sdk.seconds("limitful.job"); !maps.Equal(got, map[string]float64{"component=batches": 15}) {
			t.Errorf("running time: got %v", got)
		}
	})
}

// The wait for a rate is a wait like any other.
func TestThroughputWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("search")
		c, err := limitful.NewThroughputController(1, time.Minute, limitful.TokenBucket(1), limitful.WithObserver(o.Observe))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := o.Do(t.Context(), c, nothing); err != nil {
				t.Error(err)
			}
		}
		c.Close(limitful.Drain)
		wantCounts(t, "spans", sdk.waits(), map[string]int{"component=search": 2})
		if got := sdk.seconds("limitful.queue_wait"); !maps.Equal(got, map[string]float64{"component=search": 60}) {
			t.Errorf("waited %v", got)
		}
		wantCounts(t, "finished", sdk.counts("limitful.jobs.finished"), map[string]int{"component=search,outcome=succeeded": 2})
	})
}
