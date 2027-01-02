package limitful

import (
	"context"
	"slices"
)

// flushBarrier waits for every item up to a place in the order of submission.
type flushBarrier struct {
	last uint64
	open int // items up to last whose callers have not been released
	done chan struct{}
}

// flush starts what is queued and waits for the outcomes of all items so far.
func (b *batcher[I, O]) flush(ctx context.Context) error {
	if ctx == nil {
		return invalid("ctx", "must not be nil")
	}
	if ctx.Err() != nil {
		return &Error{Kind: ErrCancelled, Cause: causeOf(ctx)}
	}
	barrier := &flushBarrier{done: make(chan struct{})}
	var fx batchEffects[I, O]
	b.mu.Lock()
	b.closeWindow()
	b.pump(b.config.clock.Now(), &fx)
	barrier.last, barrier.open = b.sequence, b.undelivered
	if barrier.open == 0 {
		close(barrier.done)
	} else {
		b.barriers = append(b.barriers, barrier)
	}
	b.mu.Unlock()
	b.apply(&fx)

	select {
	case <-barrier.done:
		return nil
	case <-ctx.Done():
		b.mu.Lock()
		b.barriers = slices.DeleteFunc(b.barriers, func(other *flushBarrier) bool { return other == barrier })
		b.mu.Unlock()
		return &Error{Kind: ErrCancelled, Cause: causeOf(ctx)}
	}
}

// countDelivered releases the flushes that waited for these items. It returns
// how many of them Close waits for: all but those refused by a shutdown.
func (b *batcher[I, O]) countDelivered(items []*batchItem[I, O]) int {
	counted := 0
	for _, it := range items {
		if it.sequence == 0 {
			continue
		}
		counted++
		for _, barrier := range b.barriers {
			if it.sequence > barrier.last {
				continue
			}
			barrier.open--
			if barrier.open == 0 {
				close(barrier.done)
			}
		}
	}
	b.undelivered -= counted
	b.barriers = slices.DeleteFunc(b.barriers, func(barrier *flushBarrier) bool { return barrier.open == 0 })
	return counted
}
