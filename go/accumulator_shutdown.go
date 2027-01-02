package limitful

import "time"

func (b *batcher[I, O]) close(mode ShutdownMode) {
	// Deferred, because an observer may end this goroutine in shut.
	defer b.awaitEnd()
	b.shut(mode)
}

// awaitEnd waits for the end of the shutdown and, in the first call, brings it
// about.
func (b *batcher[I, O]) awaitEnd() {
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
