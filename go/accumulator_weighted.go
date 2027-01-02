package limitful

import (
	"context"
	"strconv"
	"time"
)

// OverMaxPolicy says what happens to an item that is heavier than a whole
// batch may be.
type OverMaxPolicy int

const (
	// OverMaxReject refuses the item with [ErrInvalidWeight].
	OverMaxReject OverMaxPolicy = iota
	// OverMaxRunAlone runs the item as a batch of its own. That is the only
	// batch that may exceed the limit.
	OverMaxRunAlone
)

// String returns the policy's stable lower-case name.
func (p OverMaxPolicy) String() string {
	switch p {
	case OverMaxReject:
		return "reject"
	case OverMaxRunAlone:
		return "run-alone"
	}
	return "over-max-policy(" + strconv.Itoa(int(p)) + ")"
}

// WeightedSnapshot is the state of a [WeightedAsyncAccumulator] at one instant.
type WeightedSnapshot struct {
	BatchSnapshot
	// QueuedWeight is the total weight of the queued items.
	QueuedWeight int
}

// WeightedAsyncAccumulator is an [AsyncAccumulator] whose batches are bounded by
// the total weight of their items, such as bytes or tokens. Create one with
// [NewWeightedAsyncAccumulator] and share it: it is safe for concurrent use.
type WeightedAsyncAccumulator[I, O any] struct {
	batcher *batcher[I, O]
}

// NewWeightedAsyncAccumulator returns an accumulator whose batches weigh at most
// maxBatchWeight. An item that does not fit into a batch starts the next one; it
// is never split or dropped. [WithMaxBatchSize] also bounds the number of items.
// For everything else, see [NewAsyncAccumulator].
//
// The weight function is called once per item, by the submitting goroutine. An
// item that weighs less than one, or whose weight function panics, is refused
// with [ErrInvalidWeight]. overMax decides about items above maxBatchWeight.
//
// The error matches [ErrInvalidConfig] when an argument or option has an
// invalid value, or options contradict each other.
func NewWeightedAsyncAccumulator[I, O any](
	batch func(ctx context.Context, items []I) ([]Outcome[O], error),
	maxBatchWeight int, weight func(item I) int, interval time.Duration, overMax OverMaxPolicy,
	options ...WeightedOption,
) (*WeightedAsyncAccumulator[I, O], error) {
	return NewWeightedAsyncAccumulatorWith(batch, maxBatchWeight, weight, interval, overMax, BatchOptions[I, O]{}, options...)
}

// NewWeightedAsyncAccumulatorWith is [NewWeightedAsyncAccumulator] with
// [BatchOptions]. InputKey cannot be combined with [WithLenient].
func NewWeightedAsyncAccumulatorWith[I, O any](
	batch func(ctx context.Context, items []I) ([]Outcome[O], error),
	maxBatchWeight int, weight func(item I) int, interval time.Duration, overMax OverMaxPolicy,
	functions BatchOptions[I, O], options ...WeightedOption,
) (*WeightedAsyncAccumulator[I, O], error) {
	switch {
	case maxBatchWeight <= 0:
		return nil, invalid("maxBatchWeight", "must be positive, got %d", maxBatchWeight)
	case weight == nil:
		return nil, invalid("weight", "must not be nil")
	case overMax != OverMaxReject && overMax != OverMaxRunAlone:
		return nil, invalid("overMax", "unknown policy %d", overMax)
	}
	c, err := resolve(options, WeightedOption.weightedOption)
	if err != nil {
		return nil, err
	}
	limits := batchLimits{size: c.maxBatchSize, weight: maxBatchWeight, overMax: overMax}
	b, err := newBatcher(batch, limits, interval, functions, c)
	if err != nil {
		return nil, err
	}
	b.weigh = weight
	return &WeightedAsyncAccumulator[I, O]{b}, nil
}

// Submit adds input to a batch and blocks until it has its outcome. Its errors
// are those of [AsyncAccumulator.Submit], and an [*Error] of category
// [ErrInvalidWeight] for an item that can never be batched.
func (a *WeightedAsyncAccumulator[I, O]) Submit(ctx context.Context, input I) (O, error) {
	return a.batcher.submit(ctx, input)
}

// Enqueue adds input to a batch and returns without waiting for the outcome. See
// [AsyncAccumulator.Enqueue]; the categories of its error are those of
// [WeightedAsyncAccumulator.Submit].
func (a *WeightedAsyncAccumulator[I, O]) Enqueue(ctx context.Context, input I) (*Receipt[O], error) {
	return a.batcher.enqueue(ctx, input)
}

// Flush starts batches with the queued items now and returns when every item
// submitted before it has its outcome. See [AsyncAccumulator.Flush], also for
// its errors.
func (a *WeightedAsyncAccumulator[I, O]) Flush(ctx context.Context) error {
	return a.batcher.flush(ctx)
}

// Snapshot returns the accumulator's state now.
func (a *WeightedAsyncAccumulator[I, O]) Snapshot() WeightedSnapshot {
	snapshot, weight := a.batcher.snapshot()
	return WeightedSnapshot{BatchSnapshot: snapshot, QueuedWeight: weight}
}

// Subscribe returns a stream of the accumulator's events. See
// [AsyncAccumulator.Subscribe].
func (a *WeightedAsyncAccumulator[I, O]) Subscribe(buffer int) *Subscription {
	return a.batcher.hub.subscribe(buffer)
}

// Close refuses new items and returns once every batch function and every
// compensation has returned. See [AsyncAccumulator.Close].
func (a *WeightedAsyncAccumulator[I, O]) Close(mode ShutdownMode) { a.batcher.close(mode) }

// Done returns a channel that is closed when [WeightedAsyncAccumulator.Close]
// has finished.
func (a *WeightedAsyncAccumulator[I, O]) Done() <-chan struct{} { return a.batcher.done }
