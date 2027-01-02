package limitful_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// AA-018, LC-001: a drain runs everything queued, the partial batch too,
// without waiting for the window.
// LC-004, LC-005, QA-016: it refuses newcomers, and Close returns only when
// the last function has.
func TestAccumulatorDrain(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{}, limitful.WithMaxConcurrentBatches(2))
		start := time.Now()
		receipts := enqueue(t, a, 1)
		closed := closingAny(a, limitful.Drain)
		d.wantBatches(t, []int{1})
		if time.Since(start) != 0 {
			t.Error("the drain waited for the window")
		}
		_, err := a.Enqueue(t.Context(), 9)
		wantRefusal(t, err, limitful.ErrClosed, "")
		if errors.Is(err, limitful.ErrCancelled) {
			t.Error("ErrClosed matches ErrCancelled")
		}
		_, err = a.Submit(t.Context(), 9)
		wantRefusal(t, err, limitful.ErrClosed, "")
		pass(time.Hour)
		if isClosed(closed) || isClosed(a.Done()) || d.call(t, 0).ctx.Err() != nil {
			t.Error("the drain did not wait for the batch")
		}
		d.call(t, 0).succeed()
		<-closed
		<-a.Done()
		wantValues(t, receipts, 10)
		a.Close(limitful.CancelPending) // harmless
	})
}

func TestAccumulatorDrainRunsTheBacklog(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		receipts := enqueue(t, a, 1, 2, 3, 4, 5, 6, 7)
		closed := closingAny(a, limitful.Drain)
		for i := range 3 {
			if isClosed(closed) {
				t.Error("closed early")
			}
			d.call(t, i).succeed()
		}
		<-closed
		wantValues(t, receipts, 10, 20, 30, 40, 50, 60, 70)
		d.wantBatches(t, []int{1, 2, 3}, []int{4, 5, 6}, []int{7})
	})
}

// AA-019, AA-036, LC-002: cancel-pending cancels queued items, ends the
// contexts of running batches and tells their callers at once. Close still
// waits for the function.
func TestAccumulatorCancelPending(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{})
		running := enqueue(t, a, 1, 2)
		queued := enqueue(t, a, 3)
		call := d.call(t, 0)
		closed := closingAny(a, limitful.CancelPending)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, running...)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, queued...)
		for _, r := range append(running, queued...) {
			if _, err := r.Result(); !errors.Is(err, limitful.ErrClosed) {
				t.Errorf("shutdown is not the cause of %v", err)
			}
		}
		if !errors.Is(context.Cause(call.ctx), limitful.ErrClosed) {
			t.Errorf("the batch's context ended with %v", context.Cause(call.ctx))
		}
		if isClosed(closed) {
			t.Error("Close did not wait for the function")
		}
		call.succeed()
		<-closed
		d.wantBatches(t, []int{1, 2})
	})
}

// An open window does not hold up a shutdown in either mode.
func TestAccumulatorClosesWithAnOpenWindow(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{})
		receipts := enqueue(t, a, 1)
		a.Close(limitful.CancelPending)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, receipts...)
		d.wantBatches(t)
	})
}

// The graceful period counts from the first Close. When it ends, a drain stops
// too: queued items are cancelled and running batches lose their contexts.
func TestAccumulatorGracefulPeriod(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
			var d desk
			a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithGracefulShutdownPeriod(10*time.Second))
			running := enqueue(t, a, 1)
			queued := enqueue(t, a, 2)
			call := d.call(t, 0)
			closed := closingAny(a, mode)
			pass(10*time.Second - 1)
			wantOpen(t, running...)
			if mode == limitful.Drain {
				wantOpen(t, queued...)
			}
			pass(1)
			wantRefusals(t, limitful.ErrCancelled, limitful.Executing, running...)
			wantRefusals(t, limitful.ErrCancelled, limitful.Queued, queued...)
			if call.ctx.Err() == nil {
				t.Errorf("%v: the batch's context is alive after the period", mode)
			}
			call.succeed()
			<-closed
			d.wantBatches(t, []int{1})
		}
	})
}

// LC-010: cancel-pending cuts a drain short. LC-011: a later drain restores
// nothing. Both calls of Close wait for the same end.
func TestAccumulatorShutdownEscalates(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 1, time.Minute, hooks{})
		running := enqueue(t, a, 1)
		queued := enqueue(t, a, 2)
		draining := closingAny(a, limitful.Drain)
		wantOpen(t, append(running, queued...)...)
		cancelling := closingAny(a, limitful.CancelPending)
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, queued...)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, running...)
		again := closingAny(a, limitful.Drain)
		d.wantBatches(t, []int{1})
		if isClosed(draining) || isClosed(cancelling) || isClosed(again) {
			t.Error("a Close returned while the function ran")
		}
		d.call(t, 0).succeed()
		<-draining
		<-cancelling
		<-again
	})
}

// Callers outside a full queue are refused with ErrClosed in both modes.
func TestShutdownRefusesWaitingCallers(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
			a := build(t, tenfold, 5, time.Minute, hooks{}, limitful.WithMaxQueued(5), limitful.WithOverflow(limitful.UnboundedWait),
				limitful.WithController(blocked{}))
			enqueue(t, a, 1, 2, 3, 4, 5)
			refused := make(chan error, 2)
			go func() { _, err := a.Submit(t.Context(), 6); refused <- err }()
			go func() { _, err := a.Enqueue(t.Context(), 7); refused <- err }()
			synctest.Wait()
			closed := closingAny(a, mode)
			wantRefusal(t, <-refused, limitful.ErrClosed, "")
			wantRefusal(t, <-refused, limitful.ErrClosed, "")
			a.Close(limitful.CancelPending)
			<-closed
		}
	})
}

// blocked is a controller that never admits anything.
type blocked struct{}

func (blocked) Do(ctx context.Context, _ func(context.Context) error) error {
	<-ctx.Done()
	return ctx.Err()
}

// compensator records what it is asked to compensate.
type compensator struct {
	calls   []limitful.Compensation[int, int]
	release chan error
}

func (c *compensator) compensate(ctx context.Context, batch limitful.Compensation[int, int]) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.calls = append(c.calls, batch)
	if c.release != nil {
		return <-c.release
	}
	return nil
}

func (c *compensator) only(t testing.TB) limitful.Compensation[int, int] {
	t.Helper()
	synctest.Wait()
	if len(c.calls) != 1 {
		t.Fatalf("%d compensations, want 1", len(c.calls))
	}
	return c.calls[0]
}

// AA-037: after a success, compensation runs once for the items whose callers
// had left, with their results.
func TestCompensationAfterSuccess(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var c compensator
		a := build(t, d.batch, 4, time.Minute, hooks{Compensate: c.compensate})
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2, 3, 4)
		d.call(t, 0).succeed()
		if len(c.calls) != 0 {
			t.Error("compensated although every caller got its result")
		}

		ctx, cancel := context.WithCancel(t.Context())
		enqueue(t, a, 1)
		enqueueWith(ctx, t, a, 2)
		enqueue(t, a, 3)
		enqueueWith(ctx, t, a, 4)
		call := d.call(t, 1)
		cancel()
		pass(time.Second)
		if len(c.calls) != 0 {
			t.Error("compensated while the batch ran")
		}
		call.succeed()
		got := c.only(t)
		if !slices.Equal(got.Items, []int{2, 4}) || !slices.Equal(got.Results, outcomes{{Value: 20}, {Value: 40}}) ||
			got.Err != nil || got.TimedOut || got.Cancelled {
			t.Errorf("unexpected compensation %+v", got)
		}
	})
}

// AA-038: after a failure it gets the error and no results.
func TestCompensationAfterFailure(t *testing.T) {
	down := errors.New("connection lost")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var c compensator
		a := build(t, d.batch, 2, time.Minute, hooks{Compensate: c.compensate})
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		enqueueWith(ctx, t, a, 1)
		enqueue(t, a, 2)
		d.call(t, 0)
		cancel()
		d.call(t, 0).answer(nil, down)
		got := c.only(t)
		if !slices.Equal(got.Items, []int{1}) || got.Results != nil || got.Err != down {
			t.Errorf("unexpected compensation %+v", got)
		}
	})
}

// AA-039: a batch timeout and a shutdown affect every item, and say so.
func TestCompensationAfterTimeoutAndShutdown(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var timedOut compensator
		a := build(t, d.batch, 2, time.Minute, hooks{Compensate: timedOut.compensate}, limitful.WithBatchExecutionTimeout(time.Second))
		enqueue(t, a, 1, 2)
		pass(time.Second)
		d.call(t, 0).succeed()
		got := timedOut.only(t)
		if !slices.Equal(got.Items, []int{1, 2}) || len(got.Results) != 2 || !got.TimedOut || got.Cancelled {
			t.Errorf("after the timeout: %+v", got)
		}
		a.Close(limitful.Drain)

		var stopped compensator
		a = build(t, d.batch, 2, time.Minute, hooks{Compensate: stopped.compensate})
		enqueue(t, a, 3, 4, 5)
		call := d.call(t, 1)
		closed := closingAny(a, limitful.CancelPending)
		call.answer(nil, call.ctx.Err())
		<-closed
		got = stopped.only(t)
		if !slices.Equal(got.Items, []int{3, 4}) || got.Results != nil || !got.Cancelled || got.TimedOut || !errors.Is(got.Err, context.Canceled) {
			t.Errorf("after the shutdown: %+v", got)
		}
	})
}

// AA-040, OB-011: a compensation that fails is an event and nothing else.
// AA-041: Close waits for it, but it holds no batch slot.
func TestFailedCompensationIsAnEvent(t *testing.T) {
	lost := errors.New("undo log lost")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var events recorder
		c := compensator{release: make(chan error)}
		a := build(t, d.batch, 1, time.Minute, hooks{Compensate: c.compensate}, limitful.WithObserver(events.observe))
		ctx, cancel := context.WithCancel(t.Context())
		left := enqueueWith(ctx, t, a, 1)
		d.call(t, 0)
		cancel()
		d.call(t, 0).succeed()
		c.only(t)
		enqueue(t, a, 2)
		d.call(t, 1).succeed() // ran next to the compensation
		closed := closingAny(a, limitful.Drain)
		if isClosed(closed) {
			t.Error("Close did not wait for the compensation")
		}
		c.release <- lost
		<-closed
		c.only(t)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		failures := events.of(limitful.CompensationError)
		if len(failures) != 1 || failures[0].Err != lost || failures[0].Size != 1 || failures[0].BatchID == "" {
			t.Errorf("events %+v", failures)
		}
	})
}

// AA-039: the markers say what stopped the batch, and nothing else does.
func TestCompensationMarkers(t *testing.T) {
	type marks struct{ timedOut, cancelled bool }
	for name, test := range map[string]struct {
		options []limitful.BatchOption
		// during happens while the batch runs.
		during func(a accumulator, c *limitful.RateController, leave func())
		want   marks
	}{
		"an item's timeout": {
			[]limitful.BatchOption{limitful.WithItemExecutionTimeout(time.Second)},
			func(accumulator, *limitful.RateController, func()) { pass(time.Second) },
			marks{},
		},
		"the batch's timeout and then an item's": {
			[]limitful.BatchOption{limitful.WithItemExecutionTimeout(2 * time.Second), limitful.WithBatchExecutionTimeout(time.Second)},
			func(accumulator, *limitful.RateController, func()) { pass(2 * time.Second) },
			marks{timedOut: true},
		},
		"the batch's timeout after every caller has left": {
			[]limitful.BatchOption{limitful.WithBatchExecutionTimeout(time.Second)},
			func(_ accumulator, _ *limitful.RateController, leave func()) { leave(); pass(time.Second) },
			marks{timedOut: true},
		},
		"a drain": {
			nil,
			func(a accumulator, _ *limitful.RateController, leave func()) { leave(); closingAny(a, limitful.Drain) },
			marks{},
		},
		"the end of the graceful period": {
			[]limitful.BatchOption{limitful.WithGracefulShutdownPeriod(time.Second)},
			func(a accumulator, _ *limitful.RateController, _ func()) {
				closingAny(a, limitful.Drain)
				pass(time.Second)
			},
			marks{cancelled: true},
		},
		"a shutdown of the controller": {
			nil,
			func(_ accumulator, c *limitful.RateController, _ func()) { closingAny(c, limitful.CancelPending) },
			marks{},
		},
		"the controller's timeout": {
			nil,
			func(_ accumulator, _ *limitful.RateController, leave func()) { leave(); pass(time.Minute) },
			marks{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			forBoth(t, func(t *testing.T, build builder) {
				var d desk
				var undo compensator
				c := newRate(t, 1, limitful.WithExecutionTimeout(time.Minute))
				a := build(t, d.batch, 1, time.Minute, hooks{Compensate: undo.compensate},
					append(test.options, limitful.WithController(c))...)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				enqueueWith(ctx, t, a, 1)
				call := d.call(t, 0)
				test.during(a, c, func() { cancel(); synctest.Wait() })
				call.succeed()
				got := undo.only(t)
				if got := (marks{got.TimedOut, got.Cancelled}); got != test.want {
					t.Errorf("got %+v, want %+v", got, test.want)
				}
				a.Close(limitful.Drain)
				c.Close(limitful.Drain)
			})
		})
	}
}

// AA-037: a caller that leaves in the instant the function returns gets no
// value, so its item is compensated too.
func TestCompensationForACallerThatLeavesLast(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var undo compensator
		ctx, cancel := context.WithCancel(t.Context())
		batch := func(work context.Context, items []int) (outcomes, error) {
			cancel()
			return tenfold(work, items)
		}
		a := build(t, batch, 2, time.Minute, hooks{Compensate: undo.compensate})
		defer a.Close(limitful.Drain)
		left := enqueueWith(ctx, t, a, 1)
		stayed := enqueue(t, a, 2)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		wantValues(t, stayed, 20)
		if got := undo.only(t); !slices.Equal(got.Items, []int{1}) || !slices.Equal(got.Results, outcomes{{Value: 10}}) {
			t.Errorf("unexpected compensation %+v", got)
		}
	})
}

// The graceful period counts from the first Close, whatever later calls ask
// for, and covers a batch that the drain itself starts.
func TestAccumulatorGracefulPeriodStartsOnce(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithGracefulShutdownPeriod(10*time.Second))
		receipts := enqueue(t, a, 1) // its window is open
		closed := closingAny(a, limitful.Drain)
		d.wantBatches(t, []int{1})
		for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
			pass(4 * time.Second)
			closingAny(a, mode)
		}
		pass(2*time.Second - 1)
		wantOpen(t, receipts...)
		pass(1)
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, receipts...)
		d.call(t, 0).succeed()
		<-closed
	})
}
