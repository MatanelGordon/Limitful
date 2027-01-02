package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// AA-021, AA-032: a controller decides when a batch runs, also for a flush.
// What goes into a batch stays the same.
func TestControllerGovernsBatches(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithController(c), limitful.WithMaxConcurrentBatches(3))
		defer a.Close(limitful.Drain)
		other := hold(t.Context(), c)
		receipts := enqueue(t, a, 1, 2)
		synctest.Wait()
		receipts = append(receipts, enqueue(t, a, 3)...)
		flushed := make(chan error, 1)
		go func() { flushed <- a.Flush(t.Context()) }()
		d.wantBatches(t)
		if s := c.Snapshot(); s.Queued != 2 {
			t.Errorf("%d batches wait for the controller, want 2", s.Queued)
		}
		other.finish(nil)
		d.wantBatches(t, []int{1, 2})
		d.call(t, 0).succeed()
		d.wantBatches(t, []int{1, 2}, []int{3})
		if len(flushed) != 0 {
			t.Error("the flush did not wait")
		}
		d.call(t, 1).succeed()
		wantNil(t, <-flushed)
		wantValues(t, receipts, 10, 20, 30)
	})
}

// Items in a batch that the controller holds back are still queued: they count
// toward the bound, time out and can be cancelled. The batch runs without them,
// or is withdrawn when nobody is left.
func TestItemsHeldBackAreStillQueued(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithController(c),
			limitful.WithMaxConcurrentBatches(2), limitful.WithMaxQueued(4), limitful.WithQueueWaitTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		other := hold(t.Context(), c)
		both, leaveBoth := context.WithCancel(t.Context())
		one, leaveOne := context.WithCancel(t.Context())
		first, second := enqueueWith(both, t, a, 1), enqueueWith(both, t, a, 2)
		third := enqueueWith(one, t, a, 3)
		pass(time.Second)
		fourth := enqueueWith(t.Context(), t, a, 4)
		_, err := a.Enqueue(t.Context(), 5)
		wantRefusal(t, err, limitful.ErrQueueFull, "")

		leaveBoth()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, first, second)
		if n := c.Snapshot().Queued; n != 1 {
			t.Errorf("%d batches wait for the controller, want 1", n)
		}
		leaveOne()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, third)
		late := enqueue(t, a, 6)
		pass(10*time.Second - 1)
		wantOpen(t, fourth)
		other.finish(nil)
		d.wantBatches(t, []int{4})
		pass(time.Hour)
		wantOpen(t, fourth)
		d.call(t, 0).succeed()
		wantValues(t, []receipt{fourth}, 40)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
	})
}

// A batch that the controller refuses fails its own items with the
// controller's reason, as a failure of the work and not as a refusal by the
// accumulator.
func TestRefusedBatchFailsItsItems(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1, limitful.WithMaxQueued(1))
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithController(c), limitful.WithMaxConcurrentBatches(3))
		defer a.Close(limitful.Drain)
		held := enqueue(t, a, 1, 2)
		d.wantBatches(t, []int{1, 2})
		held = append(held, enqueue(t, a, 3, 4)...)
		d.wantBatches(t, []int{1, 2})
		refused := enqueue(t, a, 5, 6)
		wantFailures(t, limitful.ErrQueueFull, refused...)
		d.call(t, 0).succeed()
		d.call(t, 1).succeed()
		wantValues(t, held, 10, 20, 30, 40)

		c.Close(limitful.Drain)
		wantFailures(t, limitful.ErrClosed, enqueue(t, a, 7, 8)...)
		d.wantBatches(t, []int{1, 2}, []int{3, 4})
	})
}

// The function's own error and a violated contract look the same with and
// without a controller. A controller's execution timeout is named.
func TestErrorsThroughAController(t *testing.T) {
	down := errors.New("database is down")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1, limitful.WithExecutionTimeout(time.Second))
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c))
		defer a.Close(limitful.Drain)

		receipts := enqueue(t, a, 1)
		d.call(t, 0).answer(nil, down)
		_, err := resultOf(t, receipts[0])
		if task, ok := err.(*limitful.TaskError); !ok || task.Err != down {
			t.Errorf("got %T %v, want the function's error in one task error", err, err)
		}

		receipts = enqueue(t, a, 1)
		d.call(t, 1).answer(nil, nil)
		wantRefusals(t, limitful.ErrContractViolation, "", receipts...)

		receipts = enqueue(t, a, 1)
		d.call(t, 2)
		pass(time.Second)
		wantOpen(t, receipts...)
		d.call(t, 2).answer(nil, d.call(t, 2).ctx.Err())
		wantFailures(t, limitful.ErrTimedOut, receipts...)

		receipts = enqueue(t, a, 1)
		d.call(t, 3).reply <- func() (outcomes, error) { runtime.Goexit(); return nil, nil }
		if _, err := resultOf(t, receipts[0]); err == nil {
			t.Error("Goexit became a success")
		}
	})
}

// A controller that shuts down stops waiting for a running batch. The callers
// hear it at once, and the slot stays taken until the function returns.
// Compensation then gets what the function achieved.
func TestControllerLeavesARunningBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var undo compensator
		c := newRate(t, 1)
		a := build(t, d.batch, 1, time.Minute, hooks{Compensate: undo.compensate}, limitful.WithController(c))
		receipts := enqueue(t, a, 1)
		next := enqueue(t, a, 2)
		call := d.call(t, 0)
		closed := closingAny(c, limitful.CancelPending)
		wantFailures(t, limitful.ErrClosed, receipts...)
		wantOpen(t, next...)
		if call.ctx.Err() == nil {
			t.Error("the controller's shutdown did not reach the function")
		}
		call.succeed()
		<-closed
		got := undo.only(t)
		if len(got.Results) != 1 || got.Results[0].Value != 10 || got.Err != nil {
			t.Errorf("unexpected compensation %+v", got)
		}
		wantFailures(t, limitful.ErrClosed, next...)
		a.Close(limitful.Drain)
	})
}

// A shutdown takes back the batches that the controller holds.
func TestShutdownTakesBatchesBack(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c))
		other := hold(t.Context(), c)
		receipts := enqueue(t, a, 1)
		a.Close(limitful.CancelPending)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, receipts...)
		if n := c.Snapshot().Queued; n != 0 {
			t.Errorf("%d batches left behind", n)
		}
		other.finish(nil)
		d.wantBatches(t)
	})
}

// controllerFunc is a controller of the application's own.
type controllerFunc func(ctx context.Context, fn func(context.Context) error) error

func (c controllerFunc) Do(ctx context.Context, fn func(context.Context) error) error {
	return c(ctx, fn)
}

// Whatever a foreign controller does, every item gets one outcome, a batch runs
// at most once, and the accumulator can close.
func TestForeignBatchControllers(t *testing.T) {
	broken := errors.New("broken")
	for _, test := range []struct {
		name string
		do   controllerFunc
		runs int
		want func(t testing.TB, receipts ...receipt)
	}{
		{"same goroutine", func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }, 1,
			func(t testing.TB, r ...receipt) { wantValues(t, r, 10, 20) }},
		{"claims success", func(context.Context, func(context.Context) error) error { return nil }, 0,
			func(t testing.TB, r ...receipt) { wantRefusals(t, limitful.ErrContractViolation, "", r...) }},
		{"refuses", func(context.Context, func(context.Context) error) error { return broken }, 0,
			func(t testing.TB, r ...receipt) { wantFailures(t, broken, r...) }},
		{"panics", func(context.Context, func(context.Context) error) error { panic(broken) }, 0,
			func(t testing.TB, r ...receipt) { wantPanics(t, broken, r...) }},
		{"exits", func(context.Context, func(context.Context) error) error { runtime.Goexit(); return nil }, 0,
			func(t testing.TB, r ...receipt) {
				for _, one := range r {
					if _, err := resultOf(t, one); err == nil {
						t.Error("Goexit became a success")
					}
				}
			}},
		{"runs twice", func(ctx context.Context, fn func(context.Context) error) error { _ = fn(ctx); return fn(ctx) }, 1,
			func(t testing.TB, r ...receipt) { wantValues(t, r, 10, 20) }},
		{"does not wait", func(ctx context.Context, fn func(context.Context) error) error {
			started := make(chan struct{})
			go func() { close(started); _ = fn(ctx) }()
			<-started
			synctest.Wait()
			return nil
		}, 1, func(t testing.TB, r ...receipt) { wantValues(t, r, 10, 20) }},
		{"fails afterwards", func(ctx context.Context, fn func(context.Context) error) error { _ = fn(ctx); return broken }, 1,
			func(t testing.TB, r ...receipt) { wantFailures(t, broken, r...) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			forBoth(t, func(t *testing.T, build builder) {
				runs := 0
				batch := func(ctx context.Context, items []int) (outcomes, error) {
					runs++
					<-time.After(time.Second)
					return tenfold(ctx, items)
				}
				a := build(t, batch, 2, time.Minute, hooks{}, limitful.WithController(test.do))
				receipts := enqueue(t, a, 1, 2)
				pass(time.Hour)
				test.want(t, receipts...)
				a.Close(limitful.Drain)
				if runs != test.runs {
					t.Errorf("the batch ran %d times, want %d", runs, test.runs)
				}
			})
		})
	}
}

func wantPanics(t testing.TB, value any, receipts ...receipt) {
	t.Helper()
	for _, r := range receipts {
		_, err := resultOf(t, r)
		if failure, ok := errors.AsType[*limitful.PanicError](err); !ok || failure.Value != value {
			t.Errorf("got %v, want a panic with %v", err, value)
		}
	}
}

// A controller that calls the function after it has given up runs nothing.
func TestControllerThatCallsTooLate(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var late func(context.Context) error
		refused := errors.New("refused")
		c := controllerFunc(func(_ context.Context, fn func(context.Context) error) error {
			late = fn
			return refused
		})
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c))
		wantFailures(t, refused, enqueue(t, a, 1)...)
		a.Close(limitful.Drain)
		if late(t.Context()) == nil {
			t.Error("a batch that never ran reported success")
		}
		d.wantBatches(t)
	})
}

// QA-008, QA-017 under a controller: an item whose queue-wait time is over
// does not run when the controller admits its batch, even when the timer is
// late.
func TestLateTimerUnderAController(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := newPlain(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c),
			limitful.WithQueueWaitTimeout(10*time.Second), limitful.WithClock(laggingClock{time.Hour}))
		defer a.Close(limitful.Drain)
		other := hold(t.Context(), c)
		late := enqueue(t, a, 1)
		pass(11 * time.Second)
		wantOpen(t, late...)
		other.finish(nil)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		d.wantBatches(t)
	})
}

// An item in a batch that the controller holds back times out on time, not
// when the controller finally admits the batch.
func TestHeldItemTimesOutOnTime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		a := newPlain(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c), limitful.WithQueueWaitTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		other := hold(t.Context(), c)
		held := enqueue(t, a, 1)
		pass(10 * time.Second)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, held...)
		other.finish(nil)
		d.wantBatches(t)
	})
}

// A controller that fails after the function has succeeded: the callers hear
// the controller, and compensation gets what the function did.
func TestCompensationWhenOnlyTheControllerFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broken := errors.New("broken")
		var undo compensator
		c := controllerFunc(func(ctx context.Context, fn func(context.Context) error) error { _ = fn(ctx); return broken })
		a := newPlain(t, tenfold, 2, time.Minute, hooks{Compensate: undo.compensate}, limitful.WithController(c))
		receipts := enqueue(t, a, 1, 2)
		wantFailures(t, broken, receipts...)
		a.Close(limitful.Drain)
		got := undo.only(t)
		if !slices.Equal(got.Items, []int{1, 2}) || len(got.Results) != 2 || got.Results[1].Value != 20 || got.Err != nil {
			t.Errorf("unexpected compensation %+v", got)
		}
	})
}

// A controller that calls the function twice at the same time gets the one
// result for both calls, and not before it is there.
func TestControllerThatCallsTwiceAtOnce(t *testing.T) {
	down := errors.New("database is down")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		second := make(chan error, 1)
		c := controllerFunc(func(ctx context.Context, fn func(context.Context) error) error {
			go func() {
				synctest.Wait()
				second <- fn(ctx)
			}()
			return fn(ctx)
		})
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithController(c))
		receipts := enqueue(t, a, 1)
		pass(time.Second)
		if len(second) != 0 {
			t.Errorf("the second call returned %v while the batch ran", <-second)
		}
		d.call(t, 0).answer(nil, down)
		if err := <-second; err != down {
			t.Errorf("the second call returned %v", err)
		}
		wantFailures(t, down, receipts...)
		d.wantBatches(t, []int{1})
		a.Close(limitful.Drain)
	})
}
