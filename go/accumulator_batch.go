package limitful

import (
	"context"
	"errors"
	"fmt"
	"time"
)

var (
	errBatchAbandoned = errors.New("limitful: every caller of the batch has left")
	errBatchNotRun    = errors.New("limitful: the batch has ended without running")
)

// itemBatch is one batch, from the moment it holds a slot until its function has
// returned.
type itemBatch[I, O any] struct {
	id     string
	ctx    context.Context // carries nothing of any caller
	cancel context.CancelCauseFunc

	// Guarded by the batcher's lock.
	items      []*batchItem[I, O] // fixed once the batch began
	open       int                // items without an outcome before it began
	began      bool               // the function is certain to be called, once
	ended      bool               // the batch has given its slot back
	since      time.Time
	stopTimers []func() bool
	timedOut   bool
	cancelled  bool

	// Written by the call of the function and read after returned is closed.
	returned chan struct{}
	work     context.Context
	results  []Outcome[O] // one for each item
	err      error

	// Used only by the goroutine that runs the batch.
	verdict      error // what the controller said in the end
	compensation *Compensation[I, O]
}

func newItemBatch[I, O any](items []*batchItem[I, O]) *itemBatch[I, O] {
	ctx, cancel := context.WithCancelCause(context.Background())
	x := &itemBatch[I, O]{
		id:       nextID("batch"),
		ctx:      ctx,
		cancel:   cancel,
		items:    items,
		open:     len(items),
		returned: make(chan struct{}),
	}
	for _, it := range items {
		it.batch = x
	}
	return x
}

// begin commits a batch to running: from here on its items are executing. The
// lock is held.
func (b *batcher[I, O]) begin(x *itemBatch[I, O], now time.Time) {
	x.began, x.since = true, now
	for _, it := range x.items {
		b.unhold(it)
		b.disarmExpiry(it)
		it.state, it.since = itemRunning, now
	}
	if d := b.config.itemTimeout; d > 0 {
		x.stopTimers = append(x.stopTimers, b.config.clock.AfterFunc(d, func() {
			b.release(x, fmt.Errorf("the item has waited %v for its batch", d), false)
		}))
	}
	if d := b.config.batchTimeout; d > 0 {
		x.stopTimers = append(x.stopTimers, b.config.clock.AfterFunc(d, func() {
			b.release(x, fmt.Errorf("the batch has run for %v", d), true)
		}))
	}
}

// release times out every caller that still waits for a running batch. The
// batch itself goes on and keeps its slot.
func (b *batcher[I, O]) release(x *itemBatch[I, O], cause error, whole bool) {
	var fx batchEffects[I, O]
	b.mu.Lock()
	if !x.ended {
		x.timedOut = x.timedOut || whole
		b.settleOpen(x, b.config.clock.Now(), &fx, func(it *batchItem[I, O]) error {
			return it.fail(ErrTimedOut, Execution, cause)
		})
	}
	b.mu.Unlock()
	b.apply(&fx)
}

// settleOpen settles the items of a batch that have no outcome yet.
func (b *batcher[I, O]) settleOpen(x *itemBatch[I, O], now time.Time, fx *batchEffects[I, O], outcome func(*batchItem[I, O]) error) {
	for _, it := range x.items {
		if it.state != itemSettled {
			b.settle(it, outcome(it), now, fx)
		}
	}
}

// run is the goroutine of one batch. The steps are deferred because a function
// or a foreign controller may leave through runtime.Goexit, which skips
// everything else.
func (b *batcher[I, O]) run(x *itemBatch[I, O]) {
	defer b.obligations.Done()
	defer b.compensate(x)
	defer b.conclude(x)
	x.verdict = errGoexit
	if b.config.controller == nil {
		b.call(x.ctx, x)
		x.verdict = x.err
		return
	}
	x.verdict = protect(func() error {
		return b.config.controller.Do(x.ctx, func(work context.Context) error { return b.runAdmitted(work, x) })
	})
}

// runAdmitted is the job that a controller runs. The first call runs the batch;
// a controller that calls again gets the same result.
func (b *batcher[I, O]) runAdmitted(work context.Context, x *itemBatch[I, O]) error {
	var fx batchEffects[I, O]
	b.mu.Lock()
	first := !x.began && !x.ended
	if first {
		now := b.config.clock.Now()
		kept := make([]*batchItem[I, O], 0, x.open)
		for _, it := range x.items {
			if it.state == itemSettled {
				continue
			}
			if err := it.lapsed(now); err != nil {
				b.settle(it, err, now, &fx)
				continue
			}
			kept = append(kept, it)
		}
		if first = len(kept) > 0; first {
			x.items = kept
			b.begin(x, now)
		}
		b.pump(now, &fx)
	}
	began := x.began
	b.mu.Unlock()
	b.apply(&fx)

	if !began {
		return errBatchNotRun
	}
	if first {
		b.call(work, x)
	}
	<-x.returned
	return x.err
}

// call calls the batch function and matches its outcomes to the items.
func (b *batcher[I, O]) call(work context.Context, x *itemBatch[I, O]) {
	defer close(x.returned)
	inputs := make([]I, len(x.items))
	for i, it := range x.items {
		inputs[i] = it.input
	}
	x.work, x.err = work, errGoexit
	x.err = protect(func() error {
		outcomes, err := b.function(work, inputs)
		if err == nil {
			x.results, err = b.correlate(x.items, outcomes)
		}
		return err
	})
}

// failure returns why the callers of x get no outcomes, or nil. A controller
// has the last word. Without a verdict against a batch that began, the function
// must have returned.
func (x *itemBatch[I, O]) failure(controlled bool) error {
	if x.verdict == nil {
		if !x.began {
			return violated("the controller reported success without running the batch")
		}
		return x.err
	}
	if task, ok := x.verdict.(*TaskError); ok && controlled { //nolint:errorlint // only the controller's own wrapping
		return task.Err
	}
	return x.verdict
}

// failWith returns how each item reports a failure of its batch.
func failWith[I, O any](cause error) func(*batchItem[I, O]) error {
	shared := &TaskError{Err: cause}
	return func(it *batchItem[I, O]) error {
		if v, ok := cause.(*violation); ok { //nolint:errorlint // made by correlate, never wrapped
			return it.fail(ErrContractViolation, "", v)
		}
		return shared
	}
}

// conclude waits until the function has returned, gives every caller that still
// waits its outcome, and gives the slot back.
func (b *batcher[I, O]) conclude(x *itemBatch[I, O]) {
	defer x.cancel(nil)
	var fx batchEffects[I, O]
	b.mu.Lock()
	controlled := b.config.controller != nil
	if !x.began {
		now := b.config.clock.Now()
		b.settleOpen(x, now, &fx, failWith[I, O](x.failure(controlled)))
		b.end(x, now, &fx)
		b.mu.Unlock()
		b.apply(&fx)
		return
	}
	if x.verdict != nil && !isDone(x.returned) {
		// The controller no longer waits for the function, so neither do the
		// callers.
		b.settleOpen(x, b.config.clock.Now(), &fx, failWith[I, O](x.failure(controlled)))
	}
	b.mu.Unlock()
	b.apply(&fx)
	<-x.returned

	fx = batchEffects[I, O]{}
	b.mu.Lock()
	now := b.config.clock.Now()
	b.settleReturned(x, now, &fx)
	b.end(x, now, &fx)
	b.mu.Unlock()
	b.apply(&fx)
}

func isDone(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// end gives the slot of a batch back. The lock is held.
func (b *batcher[I, O]) end(x *itemBatch[I, O], now time.Time, fx *batchEffects[I, O]) {
	x.ended = true
	delete(b.batches, x)
	for _, stop := range x.stopTimers {
		stop()
	}
	b.pump(now, fx)
}

// settleReturned settles the remaining items of a batch whose function has
// returned. It notes the items whose callers missed what the function did, and
// reports errors that reach nobody.
func (b *batcher[I, O]) settleReturned(x *itemBatch[I, O], now time.Time, fx *batchEffects[I, O]) {
	failure := x.failure(b.config.controller != nil)
	fail := failWith[I, O](failure)
	missed := &Compensation[I, O]{Err: x.err, TimedOut: x.timedOut, Cancelled: x.cancelled}
	lost := func(e Event) {
		e.Kind, e.BatchID, e.Duration, e.Stage = Failed, x.id, now.Sub(x.since), Executing
		fx.events = append(fx.events, e)
	}
	for i, it := range x.items {
		informed := false
		switch {
		case it.state == itemSettled:
		case it.ctx.Err() != nil:
			// The caller's cancellation wins over whatever the function did.
			b.settle(it, it.fail(ErrCancelled, Executing, causeOf(it.ctx)), now, fx)
		case failure != nil:
			informed = x.err != nil
			b.settle(it, fail(it), now, fx)
		case x.results[i].Err != nil:
			informed = true
			b.settle(it, failWith[I, O](x.results[i].Err)(it), now, fx)
		default:
			informed = true
			it.receipt.value = x.results[i].Value
			b.settle(it, nil, now, fx)
		}
		if informed {
			continue
		}
		missed.Items = append(missed.Items, it.input)
		if x.err == nil {
			missed.Results = append(missed.Results, x.results[i])
			if err := x.results[i].Err; err != nil {
				lost(Event{JobID: it.id(), Err: failWith[I, O](err)(it)})
			}
		}
	}
	if x.err != nil && len(missed.Items) == len(x.items) && !x.stoppedBy(x.err) {
		lost(Event{Size: len(x.items), Err: &TaskError{Err: x.err}})
	}
	if b.functions.Compensate != nil && len(missed.Items) > 0 {
		x.compensation = missed
	}
}

// stoppedBy reports whether err only says that the function's context ended. A
// foreign controller may have passed none.
func (x *itemBatch[I, O]) stoppedBy(err error) bool {
	return x.work != nil && (errors.Is(err, x.work.Err()) || errors.Is(err, context.Cause(x.work)))
}

// compensate runs the caller's compensation if the batch needs one. Nobody is
// left to return its error to.
func (b *batcher[I, O]) compensate(x *itemBatch[I, O]) {
	if x.compensation == nil {
		return
	}
	err := errGoexit
	defer func() {
		if err != nil {
			b.hub.emit(Event{Kind: CompensationError, BatchID: x.id, Size: len(x.compensation.Items), Err: err})
		}
	}()
	err = protect(func() error { return b.functions.Compensate(context.Background(), *x.compensation) })
}
