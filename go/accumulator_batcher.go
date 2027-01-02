package limitful

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// batcher is the queue and the state machine behind both accumulators. It does
// not use the controllers' engine, whose jobs start one by one in order of
// priority: here one start takes as many items as fit, in order of arrival,
// and may wait for more of them.
//
// One lock guards all state. Caller code never runs under it, except for the
// Clock and the Err method of a caller's context. Methods that change state
// collect what follows from the change in a [batchEffects] value, which is
// applied after unlocking.
//
// A queued item is in exactly one place: the queue, or a batch that holds a
// slot and waits for the controller. Without a controller a batch starts at the
// moment it is formed.
type batcher[I, O any] struct {
	function  func(context.Context, []I) ([]Outcome[O], error)
	functions BatchOptions[I, O]
	weigh     func(I) int // nil when every item weighs one
	limits    batchLimits
	interval  time.Duration
	config    *config
	hub       *eventHub

	mu      sync.Mutex
	queue   itemList[I, O]
	waiting itemList[I, O] // callers outside a full queue
	batches map[*itemBatch[I, O]]struct{}
	held    int // items in batches that the controller has not admitted
	// queuedWeight is the weight of all queued items, held ones included;
	// heldWeight is the part of the held ones.
	queuedWeight, heldWeight uint64
	// window is open while the queued items wait for more to join them. Without
	// one, they start as soon as a slot is free.
	window *batchWindow

	sequence    uint64
	undelivered int // items whose caller has not been released
	barriers    []*flushBarrier

	closing   bool
	stopGrace func() bool
	// obligations counts everything Close waits for: one for each item without a
	// delivered outcome and one for each batch. It grows only under the lock
	// and, once closing, only while it is not zero.
	obligations sync.WaitGroup
	closed      atomic.Bool
	done        chan struct{}
}

// batchWindow is the time the first item after an idle period gives others to
// join it.
type batchWindow struct{ stop func() bool }

func newBatcher[I, O any](
	function func(context.Context, []I) ([]Outcome[O], error),
	limits batchLimits, interval time.Duration, functions BatchOptions[I, O], c *config,
) (*batcher[I, O], error) {
	switch {
	case function == nil:
		return nil, invalid("batch", "must not be nil")
	case interval <= 0:
		return nil, invalid("interval", "must be positive, got %v", interval)
	case functions.InputKey != nil && c.lenient:
		return nil, invalid("WithLenient", "cannot be combined with InputKey: a missing key always fails the batch")
	case c.has("WithSynchronization"):
		return nil, invalid("WithSynchronization",
			"items cannot move between instances; to share a limit on batches, give WithController a synchronized controller")
	}
	if err := c.checkOverflow(); err != nil {
		return nil, err
	}
	return &batcher[I, O]{
		function:  function,
		functions: functions,
		limits:    limits,
		interval:  interval,
		config:    c,
		hub:       newEventHub(nextID("accumulator"), c.clock, c.observer),
		batches:   make(map[*itemBatch[I, O]]struct{}),
		done:      make(chan struct{}),
	}, nil
}

// batchEffects is what a state change leaves to be done without the lock.
type batchEffects[I, O any] struct {
	stopped []stoppedBatch[I, O]
	events  []Event
	started []*itemBatch[I, O]
	settled []*batchItem[I, O]
}

type stoppedBatch[I, O any] struct {
	batch *itemBatch[I, O]
	cause error
}

func (b *batcher[I, O]) apply(fx *batchEffects[I, O]) {
	for _, s := range fx.stopped {
		s.batch.cancel(s.cause)
	}
	for _, e := range fx.events {
		b.hub.emit(e)
	}
	for _, x := range fx.started {
		go b.run(x)
	}
	if len(fx.settled) > 0 {
		b.deliver(fx.settled)
	}
}

// deliver announces outcomes and releases the callers.
func (b *batcher[I, O]) deliver(items []*batchItem[I, O]) {
	for _, it := range items {
		if it.unwatch != nil {
			it.unwatch()
		}
		if !b.hub.silent() {
			e := Event{Kind: ItemComplete, JobID: it.id(), Duration: it.spent, Err: it.receipt.err}
			if refusal, ok := e.Err.(*Error); ok { //nolint:errorlint // only the item's own error, never a cause
				e.Stage = refusal.Stage
			}
			b.hub.emit(e)
		}
		close(it.receipt.done)
	}
	b.mu.Lock()
	counted := b.countDelivered(items)
	b.mu.Unlock()
	b.obligations.Add(-counted)
}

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
	b.apply(&fx)
	b.watch(it)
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

// depth counts the items that are queued, wherever they are.
func (b *batcher[I, O]) depth() int { return b.queue.len + b.held }

func (b *batcher[I, O]) hasSlot() bool { return len(b.batches) < b.config.maxConcurrentBatches }

func (b *batcher[I, O]) queueItem(it *batchItem[I, O], now time.Time) {
	it.state, it.since = itemQueued, now
	b.queue.add(it)
	b.queuedWeight += uint64(it.weight)
	b.armExpiry(it, b.config.queueWaitTimeout, now)
}

// pump fills the room in the queue and starts every batch that may start. Every
// change that frees room or a slot, adds an item or ends the window ends with
// it.
func (b *batcher[I, O]) pump(now time.Time, fx *batchEffects[I, O]) {
	for {
		for w := b.waiting.first; w != nil && b.depth() < b.config.maxQueued; w = b.waiting.first {
			b.waiting.remove(w)
			b.disarmExpiry(w)
			close(w.admitted)
			b.queueItem(w, now)
		}
		if b.queue.len == 0 || !b.hasSlot() || b.window != nil && !b.full() {
			return
		}
		if b.window != nil && b.dropLapsed(now, fx) {
			continue // it only looked full
		}
		b.formBatch(now, fx)
	}
}

// full reports that waiting for more items is pointless: the first batch is
// complete, or the queue takes no more.
func (b *batcher[I, O]) full() bool {
	weight := int(min(b.queuedWeight-b.heldWeight, math.MaxInt))
	return b.limits.reached(b.queue.len, weight) || b.depth() >= b.config.maxQueued
}

// dropLapsed settles the queued items that must not start any more, and reports
// whether there were any.
func (b *batcher[I, O]) dropLapsed(now time.Time, fx *batchEffects[I, O]) bool {
	before := b.queue.len
	for it := b.queue.first; it != nil; {
		next := it.next
		if err := it.lapsed(now); err != nil {
			b.settle(it, err, now, fx)
		}
		it = next
	}
	return b.queue.len < before
}

func (b *batcher[I, O]) openWindow() {
	w := new(batchWindow)
	b.window = w
	w.stop = b.config.clock.AfterFunc(b.interval, func() {
		var fx batchEffects[I, O]
		b.mu.Lock()
		if b.window == w {
			b.window = nil
			b.pump(b.config.clock.Now(), &fx)
		}
		b.mu.Unlock()
		b.apply(&fx)
	})
}

func (b *batcher[I, O]) closeWindow() {
	if b.window != nil {
		b.window.stop()
		b.window = nil
	}
}

// formBatch moves the oldest items that fit into one batch and gives it a slot.
func (b *batcher[I, O]) formBatch(now time.Time, fx *batchEffects[I, O]) {
	b.closeWindow()
	var items []*batchItem[I, O]
	var excluded *batchItem[I, O]
	total := 0
	for it := b.queue.first; it != nil; it = b.queue.first {
		if err := it.lapsed(now); err != nil {
			b.settle(it, err, now, fx)
			continue
		}
		if !b.limits.fits(len(items), total, it.weight) {
			excluded = it
			break
		}
		b.queue.remove(it)
		it.state = itemHeld
		b.held++
		b.heldWeight += uint64(it.weight)
		items = append(items, it)
		total += it.weight
	}
	if len(items) == 0 {
		return
	}
	x := newItemBatch(items)
	b.batches[x] = struct{}{}
	b.obligations.Add(1)
	b.announce(x, total, excluded, fx)
	if b.config.controller == nil {
		b.begin(x, now)
	}
	fx.started = append(fx.started, x)
}

// announce reports a batch that closed at its bound and the item left out.
func (b *batcher[I, O]) announce(x *itemBatch[I, O], total int, excluded *batchItem[I, O], fx *batchEffects[I, O]) {
	if excluded == nil && !b.limits.reached(len(x.items), total) || b.hub.silent() {
		return
	}
	e := Event{Kind: MaxBatch, BatchID: x.id, Size: len(x.items)}
	if b.limits.weight > 0 {
		e.Weight = total
	}
	fx.events = append(fx.events, e)
	if excluded != nil {
		e.Kind, e.JobID = BatchExceeded, excluded.id()
		fx.events = append(fx.events, e)
	}
}

// settle gives an item that has none its outcome, and takes it out of wherever
// it still was. The value, if any, is in the receipt already.
func (b *batcher[I, O]) settle(it *batchItem[I, O], err error, now time.Time, fx *batchEffects[I, O]) {
	switch it.state {
	case itemNew:
		it.refused = true
	case itemWaiting:
		it.refused = true
		b.waiting.remove(it)
		close(it.admitted)
	case itemQueued:
		b.queue.remove(it)
		b.queuedWeight -= uint64(it.weight)
		if b.queue.len == 0 {
			b.closeWindow()
		}
	case itemHeld:
		b.unhold(it)
		it.batch.open--
		if it.batch.open == 0 {
			// Nobody is left to run it for: take it back from the controller.
			fx.stopped = append(fx.stopped, stoppedBatch[I, O]{it.batch, errBatchAbandoned})
		}
	case itemRunning, itemSettled:
	}
	b.disarmExpiry(it)
	it.state, it.receipt.err, it.spent = itemSettled, err, now.Sub(it.since)
	fx.settled = append(fx.settled, it)
}

// unhold counts an item that stops being queued inside a held batch.
func (b *batcher[I, O]) unhold(it *batchItem[I, O]) {
	b.held--
	b.heldWeight -= uint64(it.weight)
	b.queuedWeight -= uint64(it.weight)
}

// leave settles an item because its caller has left.
func (b *batcher[I, O]) leave(it *batchItem[I, O]) {
	var fx batchEffects[I, O]
	b.mu.Lock()
	if it.state != itemSettled {
		now := b.config.clock.Now()
		b.settle(it, it.fail(ErrCancelled, it.stage(), causeOf(it.ctx)), now, &fx)
		b.pump(now, &fx)
	}
	b.mu.Unlock()
	b.apply(&fx)
}

// armExpiry bounds the time an item spends in the waiting room or the queue by
// timeout, if positive.
func (b *batcher[I, O]) armExpiry(it *batchItem[I, O], timeout time.Duration, now time.Time) {
	if timeout <= 0 {
		return
	}
	it.expires = now.Add(timeout)
	waiting := it.state == itemWaiting
	it.stopExpiry = b.config.clock.AfterFunc(timeout, func() { b.expire(it, waiting) })
}

func (b *batcher[I, O]) disarmExpiry(it *batchItem[I, O]) {
	if it.stopExpiry != nil {
		it.stopExpiry()
		it.stopExpiry = nil
	}
	it.expires = time.Time{}
}

// expire settles an item if it still is where the timer was armed.
func (b *batcher[I, O]) expire(it *batchItem[I, O], waiting bool) {
	var fx batchEffects[I, O]
	b.mu.Lock()
	now := b.config.clock.Now()
	switch {
	case waiting && it.state == itemWaiting:
		b.settle(it, it.fail(ErrTimedOut, PreAdmission, nil), now, &fx)
	case !waiting && (it.state == itemQueued || it.state == itemHeld):
		b.settle(it, it.fail(ErrTimedOut, QueueWait, nil), now, &fx)
		b.pump(now, &fx)
	}
	b.mu.Unlock()
	b.apply(&fx)
}

// snapshot returns the state now and the weight of the queued items.
func (b *batcher[I, O]) snapshot() (BatchSnapshot, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := BatchSnapshot{QueueSnapshot: QueueSnapshot{Queued: b.depth(), Waiting: b.waiting.len, QueuedCost: b.depth()}}
	for x := range b.batches {
		if x.began {
			s.InFlight += len(x.items)
			s.InFlightBatches++
		}
	}
	total := 0
	for it := b.queue.first; it != nil && b.limits.fits(s.BatchSize, total, it.weight); it = it.next {
		s.BatchSize++
		total += it.weight
	}
	return s, int(min(b.queuedWeight, math.MaxInt))
}
