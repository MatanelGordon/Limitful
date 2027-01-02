package limitful_test

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// itself is a weight function for items that are their own weight.
func itself(item int) int { return item }

// WAA-003, WAA-004: an item that would overshoot starts the next batch. None is
// lost, split or reordered.
// WAA-012: a drain runs carried items as further batches.
func TestBatchNeverOvershoots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newWeightedBy(t, itself, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{})
		receipts := enqueue(t, a, 4, 5, 3, 7, 10, 1)
		d.wantBatches(t, []int{4, 5})
		closed := closingAny(a, limitful.Drain)
		for i := range 4 {
			d.call(t, i).succeed()
		}
		<-closed
		d.wantBatches(t, []int{4, 5}, []int{3, 7}, []int{10}, []int{1})
		wantValues(t, receipts, 40, 50, 30, 70, 100, 10)
	})
}

// A batch that reaches the limit exactly starts at once. One that an item does
// not fit into starts too, and with a free slot the item follows directly.
func TestWeightStartsABatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newWeightedBy(t, itself, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{}, limitful.WithMaxConcurrentBatches(3))
		enqueue(t, a, 4, 6)
		d.wantBatches(t, []int{4, 6})
		enqueue(t, a, 9)
		d.wantBatches(t, []int{4, 6})
		enqueue(t, a, 2)
		for i, call := range d.all()[1:] { // two slots: their order is open
			if len(call.items) != 1 {
				t.Errorf("batch %d: %v", i+1, call.items)
			}
		}
		for i := range 3 {
			d.call(t, i).succeed()
		}
		a.Close(limitful.Drain)
		<-a.Done()
		if events := a.Subscribe(1).Events; events != nil {
			if _, open := <-events; open {
				t.Error("an event after Close")
			}
		}
	})
}

// WAA-005: under OverMaxReject an item above the limit never enters.
func TestOverMaxReject(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newWeightedBy(t, itself, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		_, err := a.Submit(t.Context(), 11)
		wantRefusal(t, err, limitful.ErrInvalidWeight, "")
		if a.Snapshot().Queued != 0 {
			t.Error("the item was queued")
		}
	})
}

// WAA-006, WAA-007: under OverMaxRunAlone it is a batch of its own.
func TestOverMaxRunAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newWeightedBy(t, itself, limitful.OverMaxRunAlone, d.batch, 10, time.Minute, hooks{})
		receipts := enqueue(t, a, 2, 11, 3, math.MaxInt, math.MaxInt, 1)
		closed := closingAny(a, limitful.Drain)
		for i := range 6 {
			d.call(t, i).answer(make(outcomes, 1), nil)
		}
		<-closed
		d.wantBatches(t, []int{2}, []int{11}, []int{3}, []int{math.MaxInt}, []int{math.MaxInt}, []int{1})
		wantValues(t, receipts, 0, 0, 0, 0, 0, 0)
	})
}

func TestOverMaxPolicyNames(t *testing.T) {
	for policy, want := range map[limitful.OverMaxPolicy]string{
		limitful.OverMaxReject: "reject", limitful.OverMaxRunAlone: "run-alone", 9: "over-max-policy(9)",
	} {
		if policy.String() != want {
			t.Errorf("got %q, want %q", policy, want)
		}
	}
}

// WAA-001, WAA-002: an item is weighed once, at submission.
func TestItemsAreWeighedOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		var weighed atomic.Int64
		weight := func(item int) int { weighed.Add(1); return item }
		a := newWeightedBy(t, weight, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{})
		enqueue(t, a, 6, 7, 8)
		if n := weighed.Load(); n != 3 {
			t.Errorf("weighed %d times at submission", n)
		}
		closed := closingAny(a, limitful.Drain)
		for i := range 3 {
			d.call(t, i).succeed()
		}
		<-closed
		if n := weighed.Load(); n != 3 {
			t.Errorf("weighed %d times in all", n)
		}
	})
}

// Weights below one, and a weight function that panics, refuse the item.
func TestUnusableWeights(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		weight := func(item int) int {
			if item == 7 {
				panic("boom")
			}
			return item
		}
		a := newWeightedBy(t, weight, limitful.OverMaxRunAlone, tenfold, 10, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		for _, item := range []int{0, -1, math.MinInt, 7} {
			_, err := a.Submit(t.Context(), item)
			wantRefusal(t, err, limitful.ErrInvalidWeight, "")
			if _, panicked := errors.AsType[*limitful.PanicError](err); panicked != (item == 7) {
				t.Errorf("item %d: %v", item, err)
			}
		}
	})
}

// WAA-010: a carried item keeps its queue-wait timeout and can be cancelled.
// WAA-011: snapshots report the weight that waits.
func TestCarriedItemsAreStillQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newWeightedBy(t, itself, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{}, limitful.WithQueueWaitTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		enqueue(t, a, 9)
		late := enqueue(t, a, 8)
		left := enqueueWith(ctx, t, a, 7)
		if s := a.Snapshot(); s.Queued != 2 || s.QueuedWeight != 15 || s.BatchSize != 1 || s.InFlight != 1 || s.InFlightBatches != 1 {
			t.Errorf("snapshot %+v", s)
		}
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, left)
		if s := a.Snapshot(); s.Queued != 1 || s.QueuedWeight != 8 {
			t.Errorf("snapshot %+v", s)
		}
		pass(10 * time.Second)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		d.call(t, 0).succeed()
		d.wantBatches(t, []int{9})
	})
}

// A count bound next to the weight bound: the one reached first closes the
// batch.
func TestWeightAndSizeBounds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a, err := limitful.NewWeightedAsyncAccumulator(d.batch, 10, itself, time.Minute, limitful.OverMaxReject, limitful.WithMaxBatchSize(3))
		if err != nil {
			t.Fatal(err)
		}
		enqueue(t, a, 1, 2, 1, 1, 9, 1)
		closed := closingAny(a, limitful.Drain)
		for i := range 3 {
			d.call(t, i).succeed()
		}
		<-closed
		d.wantBatches(t, []int{1, 2, 1}, []int{1, 9}, []int{1})
	})
}

// The reported weight stops at the largest int, and comes back down exactly.
func TestQueuedWeightDoesNotOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		other := hold(t.Context(), c)
		a := newWeightedBy(t, itself, limitful.OverMaxRunAlone, d.batch, 10, time.Minute, hooks{}, limitful.WithController(c))
		defer a.Close(limitful.Drain)
		enqueue(t, a, math.MaxInt, math.MaxInt, math.MaxInt, 2) // the controller holds the first one back
		want := []int{math.MaxInt, math.MaxInt, math.MaxInt, 2, 0}
		if got := a.Snapshot().QueuedWeight; got != want[0] {
			t.Errorf("%d queued, want %d", got, want[0])
		}
		other.finish(nil)
		for i := range 4 {
			call := d.call(t, i)
			if got := a.Snapshot().QueuedWeight; got != want[i+1] {
				t.Errorf("batch %d: %d queued, want %d", i, got, want[i+1])
			}
			call.answer(make(outcomes, 1), nil)
		}
	})
}
