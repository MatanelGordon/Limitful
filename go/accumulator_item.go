package limitful

import (
	"context"
	"math"
	"math/bits"
	"strconv"
	"time"
)

// itemState is where an item is in its life. These are the only transitions:
//
//	itemNew     -> itemWaiting, itemQueued, itemSettled (refused)
//	itemWaiting -> itemQueued, itemSettled (never admitted)
//	itemQueued  -> itemHeld, itemRunning, itemSettled (never ran)
//	itemHeld    -> itemRunning, itemSettled (never ran)
//	itemRunning -> itemSettled
type itemState int

const (
	itemNew itemState = iota
	// itemWaiting is outside a full queue.
	itemWaiting
	// itemQueued is admitted and in no batch.
	itemQueued
	// itemHeld is in a batch that the controller has not admitted yet. To
	// everyone outside it is still queued.
	itemHeld
	// itemRunning is in a batch whose function is certain to be called.
	itemRunning
	// itemSettled has its outcome. Its batch may still be running.
	itemSettled
)

// batchItem is one submission on its way through an accumulator.
type batchItem[I, O any] struct {
	// Set at submission and read-only afterwards.
	input  I
	ctx    context.Context
	key    string
	weight int
	number uint64 // identifies the item in events and errors

	receipt *Receipt[O]
	// admitted exists only for an item that waits outside the queue. It is
	// closed when the item leaves there.
	admitted chan struct{}
	// unwatch ends the watch on ctx, or is nil.
	unwatch func() bool

	// Guarded by the batcher's lock.
	state      itemState
	sequence   uint64    // place among all submissions, or zero after shutdown
	since      time.Time // when the item entered its state
	expires    time.Time // latest time to leave its state unharmed, or zero
	stopExpiry func() bool
	batch      *itemBatch[I, O]
	prev, next *batchItem[I, O] // neighbours in the one list that holds the item

	// Written once, when the item is settled, and read after that.
	refused bool // it was never admitted
	spent   time.Duration
}

// id returns the correlation ID. It is formatted only when something shows it.
func (it *batchItem[I, O]) id() string { return "item-" + strconv.FormatUint(it.number, 10) }

// fail returns a decision by Limitful about this item.
func (it *batchItem[I, O]) fail(kind error, stage Stage, cause error) *Error {
	return &Error{Kind: kind, Stage: stage, JobID: it.id(), Cause: cause}
}

// stage returns the stage of a cancellation that happens now.
func (it *batchItem[I, O]) stage() Stage {
	switch it.state {
	case itemWaiting:
		return PreAdmission
	case itemRunning:
		return Executing
	case itemNew, itemQueued, itemHeld, itemSettled:
	}
	return Queued
}

// endStage returns the stage for the event about a settled item. The error alone
// does not say whether a batch ran: its function may return the same refusal of
// a controller as the one that keeps a batch from starting.
func (it *batchItem[I, O]) endStage() Stage {
	refusal, own := it.receipt.err.(*Error) //nolint:errorlint // only the item's own error, never a cause
	if own && refusal.Stage != "" {
		return refusal.Stage
	}
	// Without a stage of its own, the item ended together with its batch, and
	// began no longer changes.
	if it.batch == nil || it.batch.began {
		return ""
	}
	if task, ok := it.receipt.err.(*TaskError); ok { //nolint:errorlint // as above
		if refusal, ok := task.Err.(*Error); ok { //nolint:errorlint // only the controller's own refusal
			switch refusal.Stage {
			case PreAdmission, QueueWait, Queued:
				return refusal.Stage
			case Execution, Executing: // not of this batch
			}
		}
	}
	return Queued
}

// lapsed returns why an item that is about to start must not, or nil. Neither
// the watch on its context nor its timer may have fired yet.
func (it *batchItem[I, O]) lapsed(now time.Time) error {
	if it.ctx.Err() != nil {
		return it.fail(ErrCancelled, it.stage(), causeOf(it.ctx))
	}
	if !it.expires.IsZero() && now.After(it.expires) {
		return it.fail(ErrTimedOut, QueueWait, nil)
	}
	return nil
}

// itemList is a first-in first-out list of items, from which any item can
// leave without a search.
type itemList[I, O any] struct {
	first, last *batchItem[I, O]
	len         int
	weight      weightSum
}

func (l *itemList[I, O]) add(it *batchItem[I, O]) {
	it.prev, it.next = l.last, nil
	if l.last == nil {
		l.first = it
	} else {
		l.last.next = it
	}
	l.last = it
	l.len++
	l.weight = l.weight.plus(weigh(it.weight))
}

// remove takes it, which must be in the list, out of it.
func (l *itemList[I, O]) remove(it *batchItem[I, O]) {
	if it.prev == nil {
		l.first = it.next
	} else {
		it.prev.next = it.next
	}
	if it.next == nil {
		l.last = it.prev
	} else {
		it.next.prev = it.prev
	}
	it.prev, it.next = nil, nil
	l.len--
	l.weight = l.weight.minus(weigh(it.weight))
}

// weightSum is the exact total of any number of weights. Two items may weigh
// more together than an int, or three than a uint64, can hold.
type weightSum struct{ high, low uint64 }

// weigh returns the sum of one weight, which is not negative.
func weigh(weight int) weightSum { return weightSum{low: uint64(weight)} }

func (s weightSum) plus(other weightSum) weightSum {
	low, carry := bits.Add64(s.low, other.low, 0)
	return weightSum{s.high + other.high + carry, low}
}

func (s weightSum) minus(other weightSum) weightSum {
	low, borrow := bits.Sub64(s.low, other.low, 0)
	return weightSum{s.high - other.high - borrow, low}
}

// int returns the total, or the largest int if it is above that.
func (s weightSum) int() int {
	if s.high > 0 || s.low > math.MaxInt {
		return math.MaxInt
	}
	return int(s.low)
}

// batchLimits bounds one batch. Zero means no bound.
type batchLimits struct {
	size    int
	weight  int
	overMax OverMaxPolicy
}

// fits reports whether an item may join a batch of count items that weigh
// total. An empty batch takes any admitted item, also one above the limit,
// which nothing can join afterwards.
func (l batchLimits) fits(count, total, weight int) bool {
	if count == 0 {
		return true
	}
	return (l.size == 0 || count < l.size) && (l.weight == 0 || weight <= l.weight-total)
}

// reached reports whether a batch can take no further item of any weight.
func (l batchLimits) reached(count, total int) bool {
	return l.size > 0 && count >= l.size || l.weight > 0 && total >= l.weight
}
