package limitful_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// AA-013, AA-034, AA-035: a caller that leaves a queued item takes the item
// with it and leaves its siblings alone.
// QA-009: also when a full batch starts in the same instant.
func TestCancelledQueuedItemIsInNoBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancelCause(t.Context())
		gone := enqueueWith(ctx, t, a, 1)
		cancel(errors.New("client left"))
		// Without waiting: the accumulator may not have heard of it yet.
		receipts := enqueue(t, a, 2, 3, 4)
		d.wantBatches(t, []int{2, 3, 4})
		d.call(t, 0).succeed()
		wantValues(t, receipts, 20, 30, 40)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, gone)
		if _, err := gone.Result(); !errors.Is(err, context.Canceled) || err.Error() == "" {
			t.Errorf("the cause is missing from %v", err)
		}
	})
}

// An item whose context has already ended is refused.
func TestEndedContextIsRefused(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		r, err := a.Enqueue(ctx, 1)
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
		if r != nil {
			t.Error("a receipt next to an error")
		}
		_, err = a.Submit(ctx, 1)
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
		d.wantBatches(t)
	})
}

// AA-025, AA-035, QA-021: a caller that leaves a running batch hears it at
// once. The batch and its siblings do not notice.
// QA-024: a deadline of the caller counts the same.
func TestCallerLeavesARunningBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		cancelled, cancel := context.WithCancel(t.Context())
		defer cancel()
		timed, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		first := enqueueWith(cancelled, t, a, 1)
		second := enqueueWith(timed, t, a, 2)
		third := enqueue(t, a, 3)
		call := d.call(t, 0)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, first)
		wantOpen(t, second)
		pass(time.Second)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, second)
		if _, err := second.Result(); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the deadline is missing from %v", err)
		}
		if call.ctx.Err() != nil {
			t.Error("a caller cancelled a batch that others share")
		}
		call.succeed()
		wantValues(t, third, 30)
		if value, err := first.Result(); value != 0 || err == nil {
			t.Errorf("the late value reached the caller: %d, %v", value, err)
		}
	})
}

// Even when every caller has left, the batch goes on and keeps its slot.
func TestBatchWithoutCallersKeepsItsSlot(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		left := enqueueWith(ctx, t, a, 1)
		next := enqueue(t, a, 2)
		call := d.call(t, 0)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		d.wantBatches(t, []int{1})
		if call.ctx.Err() != nil {
			t.Error("the batch was cancelled")
		}
		call.succeed()
		d.call(t, 1).succeed()
		wantValues(t, next, 20)
	})
}

// A caller that has left does not get a value that arrives in the same instant.
func TestCancellationWinsOverTheValue(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		ctx, cancel := context.WithCancel(t.Context())
		batch := func(ctx context.Context, items []int) (outcomes, error) {
			cancel()
			return tenfold(ctx, items)
		}
		a := build(t, batch, 2, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		left := enqueueWith(ctx, t, a, 1)
		stayed := enqueue(t, a, 2)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		wantValues(t, stayed, 20)
	})
}

// AA-012, QA-008: an item that waited too long is removed and never runs.
// AA-016, QA-015: once its batch runs, that timer is off.
func TestQueueWaitTimeout(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithQueueWaitTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		running := enqueue(t, a, 1)
		pass(5 * time.Second)
		late := enqueue(t, a, 2)
		pass(5 * time.Second)
		kept := enqueue(t, a, 3)
		pass(5*time.Second - 1)
		wantOpen(t, late...)
		pass(1)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		wantOpen(t, running...)
		d.call(t, 0).succeed()
		d.wantBatches(t, []int{1}, []int{3})
		pass(time.Hour)
		d.call(t, 1).succeed()
		wantValues(t, append(running, kept...), 10, 30)
	})
}

// laggingClock reads real time but fires timers late.
type laggingClock struct{ lag time.Duration }

func (laggingClock) Now() time.Time { return time.Now() }
func (c laggingClock) AfterFunc(d time.Duration, fn func()) func() bool {
	return time.AfterFunc(d+c.lag, fn).Stop
}

// QA-008, QA-017: an expired item never starts, even when its timer is late.
func TestLateTimerStartsNoExpiredItem(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{},
			limitful.WithQueueWaitTimeout(10*time.Second), limitful.WithClock(laggingClock{time.Hour}))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1)
		late := enqueue(t, a, 2)
		pass(11 * time.Second)
		wantOpen(t, late...)
		d.call(t, 0).succeed()
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		d.wantBatches(t, []int{1})
	})
}

// AA-024, AA-035: an item's own timeout releases its caller, counted from the
// start of the batch, and the batch goes on.
func TestItemExecutionTimeout(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithItemExecutionTimeout(time.Second))
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1)
		pass(time.Minute)
		call := d.call(t, 0)
		pass(time.Second - 1)
		wantOpen(t, receipts...)
		pass(1)
		wantRefusals(t, limitful.ErrTimedOut, limitful.Execution, receipts...)
		if call.ctx.Err() != nil {
			t.Error("an item's timeout cancelled the batch")
		}
		next := enqueue(t, a, 2, 3)
		d.wantBatches(t, []int{1})
		call.succeed()
		d.call(t, 1).succeed()
		wantValues(t, next, 20, 30)
	})
}

// AA-014: the batch timeout releases every caller that still waits. It does not
// stop the function, which keeps its slot.
func TestBatchExecutionTimeout(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithBatchExecutionTimeout(time.Second))
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		left := enqueueWith(ctx, t, a, 1)
		stayed := enqueue(t, a, 2)
		call := d.call(t, 0)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		next := enqueue(t, a, 3, 4)
		pass(time.Second)
		wantRefusals(t, limitful.ErrTimedOut, limitful.Execution, stayed...)
		if call.ctx.Err() != nil {
			t.Error("the timeout stopped the batch")
		}
		d.wantBatches(t, []int{1, 2})
		call.succeed()
		d.call(t, 1).succeed()
		wantValues(t, next, 30, 40)
	})
}

// QA-023: without a timeout, nothing ends a running batch.
func TestBatchesHaveNoDefaultTimeout(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1)
		pass(1000 * time.Hour)
		wantOpen(t, receipts...)
		d.call(t, 0).succeed()
		wantValues(t, receipts, 10)
	})
}

// QA-001, QA-002, QA-003, QA-010, QA-011: a full queue refuses the newcomer at
// once and keeps what it holds.
func TestFullQueueRefusesTheNewcomer(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithMaxQueued(3))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		queued := enqueue(t, a, 3, 4, 5)
		_, err := a.Enqueue(t.Context(), 6)
		wantRefusal(t, err, limitful.ErrQueueFull, "")
		_, err = a.Submit(t.Context(), 6)
		wantRefusal(t, err, limitful.ErrQueueFull, "")
		for i := range 3 {
			d.call(t, i).succeed()
		}
		wantValues(t, queued, 30, 40, 50)
		d.wantBatches(t, []int{1, 2}, []int{3, 4}, []int{5})
	})
}

// QA-022: the default bound is 1024 items.
func TestAccumulatorDefaultQueueBound(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{})
		enqueue(t, a, 0)
		for i := range 1024 {
			enqueue(t, a, i)
		}
		_, err := a.Enqueue(t.Context(), 1)
		wantRefusal(t, err, limitful.ErrQueueFull, "")
		d.call(t, 0).answer(nil, errors.New("give up"))
		closed := closingAny(a, limitful.CancelPending)
		d.call(t, 1).succeed()
		<-closed
	})
}

// A queue smaller than a batch is as full as the batch can get: it does not sit
// out the window and refuse newcomers meanwhile.
func TestFullQueueStartsAPartialBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 100, time.Minute, hooks{}, limitful.WithMaxQueued(3))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		d.wantBatches(t)
		enqueue(t, a, 3)
		d.wantBatches(t, []int{1, 2, 3})
		d.call(t, 0).succeed()
	})
}

// QA-004, QA-005: callers wait for room up to the bound of the waiting room.
// AA-015, QA-007, QA-013: one that gives up or times out there never enters.
func TestAccumulatorWaitingRoom(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(3),
			limitful.WithPreAdmissionTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		type answer struct {
			value int
			err   error
		}
		submit := func(ctx context.Context, item int) <-chan answer {
			done := make(chan answer, 1)
			go func() {
				value, err := a.Submit(ctx, item)
				done <- answer{value, err}
			}()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		submit(t.Context(), 1)
		submit(t.Context(), 2)
		left := submit(ctx, 3)
		late := submit(t.Context(), 4)
		cancel()
		wantRefusal(t, (<-left).err, limitful.ErrCancelled, limitful.PreAdmission)
		pass(10 * time.Second)
		wantRefusal(t, (<-late).err, limitful.ErrTimedOut, limitful.PreAdmission)

		waiting := submit(t.Context(), 6)
		enqueued := make(chan receipt, 1)
		go func() { enqueued <- enqueueWith(t.Context(), t, a, 7) }()
		synctest.Wait()
		submit(t.Context(), 8)
		_, err := a.Submit(t.Context(), 9)
		wantRefusal(t, err, limitful.ErrWaitingRoomFull, "")
		if len(enqueued) != 0 {
			t.Error("Enqueue returned before the item was admitted")
		}
		for i := range 5 {
			d.call(t, i).succeed()
		}
		if got := <-waiting; got.err != nil || got.value != 60 {
			t.Errorf("waiting caller got %v", got)
		}
		wantValues(t, []receipt{<-enqueued}, 70)
	})
}

// QA-020: an unbounded waiting room takes everyone.
func TestAccumulatorUnboundedWaiting(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		a := build(t, func(ctx context.Context, items []int) (outcomes, error) {
			pass(time.Second)
			return tenfold(ctx, items)
		}, 10, time.Minute, hooks{}, limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.UnboundedWait))
		defer a.Close(limitful.Drain)
		for i := range 50 {
			go func() {
				if value, err := a.Submit(t.Context(), i); err != nil || value != i*10 {
					t.Errorf("item %d: %d, %v", i, value, err)
				}
			}()
		}
		synctest.Wait()
		wantNil(t, a.Flush(t.Context()))
	})
}

// A closed accumulator leaves no timer behind, whatever was configured.
func TestAccumulatorLeavesNoTimer(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithClock(clock),
			limitful.WithQueueWaitTimeout(time.Hour), limitful.WithItemExecutionTimeout(time.Hour),
			limitful.WithBatchExecutionTimeout(time.Hour), limitful.WithGracefulShutdownPeriod(time.Hour))
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers before the first item", n)
		}
		enqueue(t, a, 1)
		clock.Advance(time.Minute)
		d.call(t, 0).succeed()
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers while idle", n)
		}
		ctx, cancel := context.WithCancel(t.Context())
		gone := enqueueWith(ctx, t, a, 9)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, gone)
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers after the only item has left", n)
		}
		enqueue(t, a, 2, 3, 4)
		d.call(t, 1)
		closed := closingAny(a, limitful.Drain)
		d.call(t, 1).succeed()
		d.call(t, 2).succeed()
		<-closed
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers after Close", n)
		}
	})
}

// stale is a context that has ended without saying so on its channel, as a
// context does between its end and the run of its AfterFunc.
type stale struct {
	context.Context
	err error
}

func (s *stale) Err() error { return s.err }

// QA-009 without the help of the scheduler: the caller has left, its AfterFunc
// has not run yet, and the batch becomes full.
func TestEndedContextIsInNoBatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a := newPlain(t, d.batch, 2, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		gone := &stale{Context: context.WithoutCancel(t.Context())}
		left := enqueueWith(gone, t, a, 1)
		gone.err = context.Canceled
		stayed := enqueue(t, a, 2, 3)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, left)
		d.wantBatches(t, []int{2, 3})
		d.call(t, 0).succeed()
		wantValues(t, stayed, 20, 30)
	})
}

// QA-004: room in the queue goes to the callers that wait for it, in the order
// they came, whether a batch or a leaving item makes it.
func TestRoomGoesToWaitingCallersInOrder(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithMaxQueued(2),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(3), limitful.WithQueueWaitTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		enqueue(t, a, 1, 2)
		leaves, late := enqueueWith(ctx, t, a, 3), enqueue(t, a, 4)
		admitted := make(chan int, 3)
		for _, item := range []int{5, 6, 7} {
			go func() {
				enqueueWith(t.Context(), t, a, item)
				admitted <- item
			}()
			synctest.Wait()
		}
		wantAdmitted := func(want ...int) {
			t.Helper()
			synctest.Wait()
			var got []int
			for range len(admitted) {
				got = append(got, <-admitted)
			}
			slices.Sort(got) // those admitted together return in any order
			if !slices.Equal(got, want) {
				t.Errorf("admitted %v, want %v", got, want)
			}
		}
		wantAdmitted()
		pass(5 * time.Second)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, leaves)
		wantAdmitted(5)
		pass(5 * time.Second)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		wantAdmitted(6)
		d.call(t, 0).succeed()
		d.wantBatches(t, []int{1, 2}, []int{5, 6})
		wantAdmitted(7)
		d.call(t, 1).succeed()
		d.call(t, 2).succeed()
		d.wantBatches(t, []int{1, 2}, []int{5, 6}, []int{7})
	})
}

// A batch that starts makes room for more than one waiting caller at once.
func TestABatchMakesRoomForSeveralCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a, err := limitful.NewAsyncAccumulator(d.batch, 2, time.Minute,
			limitful.WithMaxQueued(2), limitful.WithOverflow(limitful.UnboundedWait))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2, 3, 4)
		for _, item := range []int{5, 6} {
			go func() { enqueueWith(t.Context(), t, a, item) }()
		}
		synctest.Wait()
		d.call(t, 0).succeed()
		if s := a.Snapshot(); s.Queued != 2 || s.Waiting != 0 {
			t.Errorf("%d queued, %d waiting", s.Queued, s.Waiting)
		}
		d.call(t, 1).succeed()
		d.call(t, 2).succeed()
	})
}

// QA-007: the pre-admission timeout ends with the admission. From then on the
// queue-wait timeout counts, from its start.
func TestAdmissionEndsThePreAdmissionTimeout(t *testing.T) {
	clocks := map[string]limitful.Clock{"stopped timer": laggingClock{}, "timer that cannot be stopped": unstoppableClock{}}
	for name, clock := range clocks {
		t.Run(name, func(t *testing.T) {
			forBoth(t, func(t *testing.T, build builder) {
				var d desk
				a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithMaxQueued(1), limitful.WithClock(clock),
					limitful.WithOverflow(limitful.UnboundedWait),
					limitful.WithPreAdmissionTimeout(10*time.Second), limitful.WithQueueWaitTimeout(20*time.Second))
				defer a.Close(limitful.Drain)
				enqueue(t, a, 1)
				enqueue(t, a, 2)
				entered := make(chan receipt, 1)
				go func() { entered <- enqueueWith(t.Context(), t, a, 3) }()
				pass(5 * time.Second)
				d.call(t, 0).succeed()
				third := <-entered
				pass(20*time.Second - 1)
				wantOpen(t, third)
				pass(1)
				wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, third)
				d.call(t, 1).succeed()
			})
		})
	}
	// Without a queue-wait timeout, an admitted item waits as long as it takes.
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.UnboundedWait), limitful.WithPreAdmissionTimeout(10*time.Second))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		entered := make(chan receipt, 1)
		go func() { entered <- enqueueWith(t.Context(), t, a, 3) }()
		synctest.Wait()
		d.call(t, 0).succeed()
		pass(time.Hour)
		d.call(t, 1).succeed()
		d.call(t, 2).succeed()
		wantValues(t, []receipt{<-entered}, 30)
	})
}

// unstoppableClock fires every timer, like one whose function already runs when
// Stop is called.
type unstoppableClock struct{}

func (unstoppableClock) Now() time.Time { return time.Now() }
func (unstoppableClock) AfterFunc(d time.Duration, fn func()) func() bool {
	time.AfterFunc(d, fn)
	return func() bool { return false }
}
