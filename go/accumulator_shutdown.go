package limitful

import (
	"context"
	"slices"
	"time"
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

func (b *batcher[I, O]) close(mode ShutdownMode) {
	b.shut(mode)
	if b.closed.CompareAndSwap(false, true) {
		b.obligations.Wait()
		b.mu.Lock()
		if b.stopGrace != nil {
			b.stopGrace()
		}
		b.mu.Unlock()
		b.hub.close()
		close(b.done)
	}
	<-b.done
}

// shut begins the shutdown, or escalates a drain. It does not wait.
func (b *batcher[I, O]) shut(mode ShutdownMode) {
	var fx batchEffects[I, O]
	b.mu.Lock()
	now := b.config.clock.Now()
	grace := b.config.gracefulShutdown
	if !b.closing {
		b.closing = true
		for w := b.waiting.first; w != nil; w = b.waiting.first {
			b.settle(w, w.fail(ErrClosed, "", nil), now, &fx)
		}
		b.closeWindow()
		if grace > 0 && b.queue.len+len(b.batches) > 0 {
			b.stopGrace = b.config.clock.AfterFunc(grace, b.endGrace)
		}
	}
	if mode == CancelPending {
		b.cancelQueued(now, &fx)
		if grace == 0 {
			b.stopRunning(now, &fx)
		}
	}
	b.pump(now, &fx)
	b.mu.Unlock()
	b.apply(&fx)
}

// endGrace stops everything that is left when the graceful period is over.
func (b *batcher[I, O]) endGrace() {
	var fx batchEffects[I, O]
	b.mu.Lock()
	now := b.config.clock.Now()
	b.cancelQueued(now, &fx)
	b.stopRunning(now, &fx)
	b.mu.Unlock()
	b.apply(&fx)
}

// cancelQueued cancels every item that has not started, also in batches that
// the controller holds back.
func (b *batcher[I, O]) cancelQueued(now time.Time, fx *batchEffects[I, O]) {
	stop := func(it *batchItem[I, O]) error { return it.fail(ErrCancelled, Queued, ErrClosed) }
	for it := b.queue.first; it != nil; it = b.queue.first {
		b.settle(it, stop(it), now, fx)
	}
	for x := range b.batches {
		if !x.began {
			b.settleOpen(x, now, fx, stop)
		}
	}
}

// stopRunning ends the context of every running batch and releases its
// callers. The batches keep their slots until their functions return.
func (b *batcher[I, O]) stopRunning(now time.Time, fx *batchEffects[I, O]) {
	for x := range b.batches {
		if x.began {
			x.cancelled = true
			fx.stopped = append(fx.stopped, stoppedBatch[I, O]{x, ErrClosed})
			b.settleOpen(x, now, fx, func(it *batchItem[I, O]) error { return it.fail(ErrCancelled, Executing, ErrClosed) })
		}
	}
}
