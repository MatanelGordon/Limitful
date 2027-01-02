package limitful

import (
	"context"
	"fmt"
)

func (b *batcher[I, O]) submit(ctx context.Context, input I) (O, error) {
	it, err := b.take(ctx, input)
	if err != nil {
		var none O
		return none, err
	}
	return it.receipt.Result()
}

func (b *batcher[I, O]) enqueue(ctx context.Context, input I) (*Receipt[O], error) {
	it, err := b.take(ctx, input)
	if err != nil {
		return nil, err
	}
	if it.admitted != nil {
		<-it.admitted
	}
	if it.refused {
		_, err := it.receipt.Result()
		return nil, err
	}
	return it.receipt, nil
}

// take brings one submission in. Its receipt announces the outcome, which may
// be a refusal; the error is only for a call that cannot be taken at all.
func (b *batcher[I, O]) take(ctx context.Context, input I) (*batchItem[I, O], error) {
	if ctx == nil {
		return nil, invalid("ctx", "must not be nil")
	}
	it := &batchItem[I, O]{
		input:   input,
		ctx:     ctx,
		weight:  1,
		number:  lastID.Add(1),
		receipt: &Receipt[O]{done: make(chan struct{})},
	}
	refusal := b.prepare(it)
	var fx batchEffects[I, O]
	b.mu.Lock()
	b.admit(it, refusal, &fx)
	b.mu.Unlock()
	b.watch(it) // first, because an observer may end this goroutine
	b.apply(&fx)
	return it, nil
}

// prepare runs the caller's functions on a new item, without the lock. It
// returns why the item can never be batched, or nil.
func (b *batcher[I, O]) prepare(it *batchItem[I, O]) error {
	if it.ctx.Err() != nil {
		return it.fail(ErrCancelled, Queued, causeOf(it.ctx))
	}
	if b.weigh != nil {
		if err := protect(func() error { it.weight = b.weigh(it.input); return nil }); err != nil {
			return it.fail(ErrInvalidWeight, "", fmt.Errorf("weight function: %w", err))
		}
		if it.weight < 1 {
			return it.fail(ErrInvalidWeight, "", fmt.Errorf("must be at least 1, got %d", it.weight))
		}
		if it.weight > b.limits.weight && b.limits.overMax == OverMaxReject {
			return it.fail(ErrInvalidWeight, "", fmt.Errorf("%d is above the batch limit of %d", it.weight, b.limits.weight))
		}
	}
	if b.functions.InputKey != nil {
		if err := protect(func() error { it.key = b.functions.InputKey(it.input); return nil }); err != nil {
			return it.fail(ErrContractViolation, "", fmt.Errorf("InputKey: %w", err))
		}
	}
	return nil
}

// watch makes an item follow its context until it is settled.
func (b *batcher[I, O]) watch(it *batchItem[I, O]) {
	if it.ctx.Done() == nil {
		return
	}
	unwatch := context.AfterFunc(it.ctx, func() { b.leave(it) })
	b.mu.Lock()
	settled := it.state == itemSettled
	if !settled {
		it.unwatch = unwatch
	}
	b.mu.Unlock()
	if settled {
		unwatch()
	}
}

// admit queues, parks or refuses a new item.
func (b *batcher[I, O]) admit(it *batchItem[I, O], refusal error, fx *batchEffects[I, O]) {
	now := b.config.clock.Now()
	it.since = now
	if b.closing {
		b.settle(it, it.fail(ErrClosed, "", nil), now, fx)
		return
	}
	b.sequence++
	it.sequence = b.sequence
	b.undelivered++
	b.obligations.Add(1)
	if refusal == nil {
		refusal = b.refuse(it)
	}
	if refusal != nil {
		b.settle(it, refusal, now, fx)
		return
	}
	if b.depth() >= b.config.maxQueued {
		it.state, it.admitted = itemWaiting, make(chan struct{})
		b.waiting.add(it)
		b.armExpiry(it, b.config.preAdmissionTimeout, now)
		return
	}
	if b.queue.len == 0 && b.hasSlot() {
		b.openWindow()
	}
	b.queueItem(it, now)
	b.pump(now, fx)
}

// refuse returns why there is no room for the item, or nil.
func (b *batcher[I, O]) refuse(it *batchItem[I, O]) error {
	switch {
	case b.depth() < b.config.maxQueued || b.config.overflow == UnboundedWait:
		return nil
	case b.config.overflow == Reject:
		return it.fail(ErrQueueFull, "", nil)
	case b.waiting.len >= b.config.maxWaiting:
		return it.fail(ErrWaitingRoomFull, "", nil)
	}
	return nil
}
