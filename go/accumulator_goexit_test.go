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

// add enqueues items on a goroutine of its own, which an observer may end.
func add(ctx context.Context, a accumulator, items ...int) {
	go func() {
		for _, item := range items {
			_, _ = a.Enqueue(ctx, item)
		}
	}()
	synctest.Wait()
}

// An observer that leaves through runtime.Goexit takes only its own goroutine
// with it: every caller gets its outcome, a flush returns, the slots are free
// again and the shutdown completes.
func TestObserverThatLeavesStrandsNoBatch(t *testing.T) {
	t.Run("before the batch starts", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			a := build(t, tenfold, 2, time.Minute, hooks{}, limitful.WithObserver(leaveOnce(limitful.MaxBatch)))
			first := enqueue(t, a, 1)
			add(t.Context(), a, 2)
			wantValues(t, first, 10)
			wantNil(t, a.Flush(t.Context()))
			a.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of the batch", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			a := build(t, d.batch, 3, time.Minute, hooks{}, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			receipts := enqueue(t, a, 1, 2, 3, 4)
			flushed := make(chan error, 1)
			go func() { flushed <- a.Flush(t.Context()) }()
			d.call(t, 0).succeed()
			wantValues(t, receipts[:3], 10, 20, 30)
			d.call(t, 1).succeed()
			wantNil(t, <-flushed)
			a.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of a timer", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithObserver(leaveOnce(limitful.ItemComplete)),
				limitful.WithBatchExecutionTimeout(time.Second))
			receipts := enqueue(t, a, 1, 2)
			pass(time.Second)
			wantRefusals(t, limitful.ErrTimedOut, limitful.Execution, receipts...)
			d.call(t, 0).succeed()
			wantNil(t, a.Flush(t.Context()))
			a.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of Close", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			running := enqueue(t, a, 1)
			queued := enqueue(t, a, 2, 3)
			if isClosed(closingAny(a, limitful.CancelPending)) {
				t.Error("Close returned while the function ran")
			}
			wantRefusals(t, limitful.ErrCancelled, limitful.Executing, running...)
			wantRefusals(t, limitful.ErrCancelled, limitful.Queued, queued...)
			d.call(t, 0).succeed()
			<-a.Done() // although Close never returned to its caller
			a.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of the submitter", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithObserver(leaveOnce(limitful.MaxBatch)))
			events := a.Subscribe(10)
			first := enqueue(t, a, 1)
			ctx, cancel := context.WithCancel(t.Context())
			add(ctx, a, 2)
			call := d.call(t, 0)
			cancel() // the item still follows its context
			synctest.Wait()
			<-events.Events // the full batch
			if e := <-events.Events; e.Kind != limitful.ItemComplete || !errors.Is(e.Err, limitful.ErrCancelled) {
				t.Errorf("unexpected event %+v", e)
			}
			call.succeed()
			wantValues(t, first, 10)
			a.Close(limitful.Drain)
		})
	})
}

// Even an observer that ends every goroutine it is called on costs no caller its
// outcome.
func TestObserverThatAlwaysLeaves(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		broken := errors.New("broken")
		ran := 0
		batch := func(ctx context.Context, items []int) (outcomes, error) {
			ran += len(items)
			pass(time.Second)
			if items[0] == 1 {
				return nil, broken
			}
			return tenfold(ctx, items)
		}
		undo := func(context.Context, limitful.Compensation[int, int]) error { return broken }
		c := newRate(t, 2, limitful.WithObserver(func(limitful.Event) { runtime.Goexit() }))
		a := build(t, batch, 3, time.Minute, hooks{Compensate: undo}, limitful.WithMaxConcurrentBatches(2),
			limitful.WithController(c), limitful.WithItemExecutionTimeout(time.Second/2),
			limitful.WithObserver(func(limitful.Event) { runtime.Goexit() }))
		for item := range 10 {
			add(t.Context(), a, item)
		}
		wantNil(t, a.Flush(t.Context()))
		go a.Close(limitful.Drain)
		<-a.Done()
		if ran != 10 {
			t.Errorf("%d items ran, want 10", ran)
		}
		go c.Close(limitful.Drain)
		<-c.Done()
	})
}

// A batch that the controller has let through runs, even if the observer of an
// item that was too late for it leaves.
func TestObserverThatLeavesCannotSkipTheBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithController(c), limitful.WithClock(laggingClock{time.Hour}),
			limitful.WithQueueWaitTimeout(10*time.Second), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		other := hold(t.Context(), c)
		late := enqueue(t, a, 1)
		pass(5 * time.Second)
		kept := enqueue(t, a, 2)
		pass(6 * time.Second)
		other.finish(nil)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		d.wantBatches(t, []int{2})
		d.call(t, 0).succeed()
		synctest.Wait()
		if !isClosed(kept[0].Done()) {
			t.Fatal("the item has no outcome")
		}
		next := enqueue(t, a, 3, 4)
		d.call(t, 1).succeed()
		wantValues(t, next, 30, 40)
		a.Close(limitful.Drain)
	})
}

// A batch whose callers the controller has sent away gives its slot back, even
// if the observer of that leaves.
func TestObserverThatLeavesCannotKeepTheSlot(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var undo compensator
		c := newRate(t, 1)
		a := build(t, d.batch, 2, time.Minute, hooks{Compensate: undo.compensate},
			limitful.WithController(c), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		receipts := enqueue(t, a, 1, 2, 3)
		call := d.call(t, 0)
		closed := closingAny(c, limitful.CancelPending)
		wantFailures(t, limitful.ErrClosed, receipts[:2]...)
		wantOpen(t, receipts[2])
		call.succeed()
		<-closed
		if got := undo.only(t); len(got.Results) != 2 {
			t.Errorf("unexpected compensation %+v", got)
		}
		wantNil(t, a.Flush(t.Context()))
		wantFailures(t, limitful.ErrClosed, receipts[2])
		a.Close(limitful.Drain)
	})
}

// exitError is an error whose comparison ends the goroutine.
type exitError struct{}

func (exitError) Error() string { return "exit" }
func (exitError) Is(error) bool { runtime.Goexit(); return false }

// The caller's own functions may leave too.
func TestBatchFunctionsThatLeaveStrandNobody(t *testing.T) {
	t.Run("weight", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			weight := func(item int) int {
				if item == 2 {
					runtime.Goexit()
				}
				return 1
			}
			a := newWeightedBy(t, weight, limitful.OverMaxReject, tenfold, 2, time.Minute, hooks{})
			receipts := enqueue(t, a, 1)
			add(t.Context(), a, 2)
			wantNil(t, a.Flush(t.Context()))
			wantValues(t, receipts, 10)
			a.Close(limitful.Drain)
		})
	})
	t.Run("InputKey", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			key := func(int) string { runtime.Goexit(); return "" }
			a := build(t, tenfold, 2, time.Minute, hooks{InputKey: key})
			add(t.Context(), a, 1)
			wantNil(t, a.Flush(t.Context()))
			a.Close(limitful.Drain)
		})
	})
	t.Run("Compensate", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			var events recorder
			undo := func(context.Context, limitful.Compensation[int, int]) error { runtime.Goexit(); return nil }
			a := build(t, d.batch, 1, time.Minute, hooks{Compensate: undo}, limitful.WithObserver(events.observe))
			enqueue(t, a, 1)
			call := d.call(t, 0)
			closed := closingAny(a, limitful.CancelPending)
			call.succeed()
			<-closed
			if n := len(events.of(limitful.CompensationError)); n != 1 {
				t.Errorf("%d events for the failed compensation", n)
			}
		})
	})
	t.Run("the error's Is", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			a := build(t, d.batch, 1, time.Minute, hooks{})
			receipts := enqueue(t, a, 1)
			call := d.call(t, 0)
			closed := closingAny(a, limitful.CancelPending)
			wantRefusals(t, limitful.ErrCancelled, limitful.Executing, receipts...)
			call.answer(nil, exitError{})
			<-closed
		})
	})
}
