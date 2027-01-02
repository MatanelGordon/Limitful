package limitful

import (
	"context"
	"time"
)

// Outcome is what a batch function returns for one item of its batch.
type Outcome[O any] struct {
	// Value is the item's result. It is ignored when Err is not nil.
	Value O
	// Err fails this item alone.
	Err error
	// Key names the item when [BatchOptions] InputKey is set, also next to an
	// Err. It is ignored otherwise.
	Key string
}

// BatchOptions are the optional functions of an accumulator. Their types depend
// on the batch, so they are not among the With options. The zero value is the
// default.
type BatchOptions[I, O any] struct {
	// InputKey returns the key of an item. With it, outcomes find their items by
	// [Outcome] Key instead of by position, in any order. It is called once per
	// item, by the submitting goroutine.
	//
	// Items of one batch with the same key either share the one outcome that has
	// it or, when there are as many outcomes as items, get one each in order. A
	// missing, unknown or surplus key fails the whole batch.
	InputKey func(item I) string
	// Compensate cleans up after a batch whose work some callers never heard of.
	// It is called once, after the batch function has returned, if at least one
	// caller had left, timed out or been stopped by a shutdown, of the
	// accumulator or of its controller, while the batch ran. The work may or may
	// not have happened, so it must be safe when there is nothing to undo.
	//
	// It runs outside the batch's slot and the controller. Close waits for it
	// and never cancels its context. Its error is reported as the event
	// [CompensationError] and not retried.
	Compensate func(ctx context.Context, batch Compensation[I, O]) error
}

// Compensation describes the part of a finished batch whose callers did not get
// its outcome.
type Compensation[I, O any] struct {
	// Items are the affected items, in batch order.
	Items []I
	// Results holds the outcome of each of Items, in the same order. It is nil
	// when the batch failed.
	Results []Outcome[O]
	// Err is why the batch failed, or nil.
	Err error
	// TimedOut reports that [WithBatchExecutionTimeout] expired.
	TimedOut bool
	// Cancelled reports that a shutdown of the accumulator stopped the batch.
	Cancelled bool
}

// Receipt is the outcome of one Enqueue, which may still be on its way. It is
// safe for concurrent use. Dropping it discards the result, not the work.
type Receipt[O any] struct {
	done  chan struct{}
	value O
	err   error
}

// Done returns a channel that is closed when the item has its outcome.
func (r *Receipt[O]) Done() <-chan struct{} { return r.done }

// Result waits for the item's outcome and returns it. The value is the zero
// value when the error is not nil. The errors are those of
// [AsyncAccumulator.Submit].
func (r *Receipt[O]) Result() (O, error) {
	<-r.done
	return r.value, r.err
}

// BatchSnapshot is the state of an [AsyncAccumulator] at one instant.
type BatchSnapshot struct {
	// QueueSnapshot counts items. Items in a batch that a controller holds back
	// are still queued.
	QueueSnapshot
	// BatchSize is the number of queued items that the next batch would take.
	BatchSize int
	// InFlightBatches is the number of batches whose function has not returned.
	InFlightBatches int
}

// AsyncAccumulator collects single items into batches, calls one function per
// batch, and gives every caller its own outcome. Create one with
// [NewAsyncAccumulator] and share it: it is safe for concurrent use.
type AsyncAccumulator[I, O any] struct {
	batcher *batcher[I, O]
}

// NewAsyncAccumulator returns an accumulator that calls batch with at most
// maxBatchSize items. A batch starts when it is full, or interval after the
// first item that arrived while the accumulator was idle. While all batch slots
// are busy, items gather and the next batch starts as soon as a slot is free.
// [WithMaxConcurrentBatches] sets the number of slots; the default is one.
// Nothing runs in the background while the accumulator is empty.
//
// The batch function returns one [Outcome] per item, in order. An error,
// a panic or a wrong number of outcomes fails every item; see [WithLenient]. The
// slice belongs to the function. Its context carries no caller's values or
// cancellation, because the batch works for several callers.
//
// A batch also starts when the queue is full, so it never holds more than
// [WithMaxQueued] items: raise that bound for larger batches.
//
// The error matches [ErrInvalidConfig] when an argument or option has an
// invalid value, or options contradict each other.
//
// Items cannot move between instances, so an accumulator does not take
// [WithSynchronization]. To share a limit on batches, pass a synchronized
// controller to [WithController].
func NewAsyncAccumulator[I, O any](
	batch func(ctx context.Context, items []I) ([]Outcome[O], error),
	maxBatchSize int, interval time.Duration, options ...AccumulatorOption,
) (*AsyncAccumulator[I, O], error) {
	return NewAsyncAccumulatorWith(batch, maxBatchSize, interval, BatchOptions[I, O]{}, options...)
}

// NewAsyncAccumulatorWith is [NewAsyncAccumulator] with [BatchOptions].
// InputKey cannot be combined with [WithLenient].
func NewAsyncAccumulatorWith[I, O any](
	batch func(ctx context.Context, items []I) ([]Outcome[O], error),
	maxBatchSize int, interval time.Duration, functions BatchOptions[I, O], options ...AccumulatorOption,
) (*AsyncAccumulator[I, O], error) {
	if maxBatchSize <= 0 {
		return nil, invalid("maxBatchSize", "must be positive, got %d", maxBatchSize)
	}
	c, err := resolve(options, AccumulatorOption.accumulatorOption)
	if err != nil {
		return nil, err
	}
	b, err := newBatcher(batch, batchLimits{size: maxBatchSize}, interval, functions, c)
	if err != nil {
		return nil, err
	}
	return &AsyncAccumulator[I, O]{b}, nil
}

// Submit adds input to a batch and blocks until it has its outcome. Calls from
// one goroutine therefore never share a batch; use [AsyncAccumulator.Enqueue]
// there.
//
// It returns a [*TaskError] when the batch function failed or returned an
// error for this item, and when the accumulator's controller refused the batch.
// Otherwise the error is an [*Error] of one of these categories:
//
//   - [ErrQueueFull] or [ErrWaitingRoomFull]: there is no room.
//   - [ErrTimedOut]: a configured timeout expired at the error's Stage.
//   - [ErrCancelled]: ctx ended, or a shutdown cancelled the item.
//   - [ErrContractViolation]: the batch function returned a wrong number of
//     outcomes or wrong keys, or InputKey panicked.
//   - [ErrClosed]: the accumulator is shutting down.
//   - [ErrInvalidConfig]: ctx is nil.
//
// At the stages [PreAdmission], [QueueWait] and [Queued] the item is in no
// batch and never will be. At [Execution] and [Executing] it is in a batch that
// goes on without this caller, whose late outcome is dropped.
func (a *AsyncAccumulator[I, O]) Submit(ctx context.Context, input I) (O, error) {
	return a.batcher.submit(ctx, input)
}

// Enqueue adds input to a batch and returns without waiting for the outcome, so
// that one goroutine can fill whole batches. An error means that the item was
// not admitted; the categories are those of [AsyncAccumulator.Submit]. With
// [WithOverflow] set to [Wait] or [UnboundedWait] it waits for room in a full
// queue.
//
// The item follows ctx until it has its outcome, also after Enqueue has
// returned.
func (a *AsyncAccumulator[I, O]) Enqueue(ctx context.Context, input I) (*Receipt[O], error) {
	return a.batcher.enqueue(ctx, input)
}

// Flush starts a batch with the queued items now, without waiting for more, and
// returns when every item submitted before it has its outcome. The outcomes, also
// failures, go to the items' callers. A flush does not exceed a limit or bypass
// the controller, and with nothing to do it returns at once.
//
// When ctx ends first, Flush returns an [*Error] of category [ErrCancelled] and
// the batches go on. A nil ctx is an [ErrInvalidConfig].
//
// Do not call it from the batch function or an observer: it would wait for
// outcomes that cannot arrive before that function has returned.
func (a *AsyncAccumulator[I, O]) Flush(ctx context.Context) error { return a.batcher.flush(ctx) }

// Snapshot returns the accumulator's state now.
func (a *AsyncAccumulator[I, O]) Snapshot() BatchSnapshot {
	snapshot, _ := a.batcher.snapshot()
	return snapshot
}

// Subscribe returns a stream of the accumulator's events that holds up to
// buffer undelivered ones. Further events are dropped and counted, so a slow
// receiver never delays an item. Stop the subscription when done.
func (a *AsyncAccumulator[I, O]) Subscribe(buffer int) *Subscription {
	return a.batcher.hub.subscribe(buffer)
}

// Close refuses new items and returns once every batch function and every
// compensation has returned. Callers waiting outside a full queue get
// [ErrClosed]. [Drain] first runs everything queued, the last partial batch
// included, without waiting for more items. [CancelPending] cancels queued
// items and, unless [WithGracefulShutdownPeriod] gives them time, ends the
// contexts of running batches and releases their callers at once.
//
// Close may be called again: CancelPending cuts a drain in progress short, and
// every call returns when the one shutdown is over. Do not call it from the
// batch function, Compensate or an observer, which it waits for. A controller
// given to [WithController] stays open.
func (a *AsyncAccumulator[I, O]) Close(mode ShutdownMode) { a.batcher.close(mode) }

// Done returns a channel that is closed when [AsyncAccumulator.Close] has
// finished.
func (a *AsyncAccumulator[I, O]) Done() <-chan struct{} { return a.batcher.done }
