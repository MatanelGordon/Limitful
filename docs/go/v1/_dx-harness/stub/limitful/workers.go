package limitful

import (
	"context"
	"time"
)

// StartupSampling selects when the first worker sample runs.
type StartupSampling int

const (
	SamplingImmediate StartupSampling = iota
	SamplingDeferred
)

// ParallelWorkers runs one recurring function (parallel-workers.md).
type ParallelWorkers struct{}

func NewParallelWorkers(work func(context.Context) error, maxWorkers int, options ...WorkerOption) (*ParallelWorkers, error) {
	panic("unimplemented")
}

func (w *ParallelWorkers) Run(ctx context.Context) error      { panic("unimplemented") }
func (w *ParallelWorkers) Close()                             { panic("unimplemented") }
func (w *ParallelWorkers) Done() <-chan struct{}              { panic("unimplemented") }
func (w *ParallelWorkers) Snapshot() WorkerSnapshot           { panic("unimplemented") }
func (w *ParallelWorkers) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// Outcome is one positional or keyed batch result.
type Outcome[O any] struct {
	Value O
	Err   error
	Key   string
}

// Receipt is the settled-later outcome of one Enqueue. Done closes when the
// item settles; Result blocks until then.
type Receipt[O any] struct{}

func (r *Receipt[O]) Done() <-chan struct{} { panic("unimplemented") }
func (r *Receipt[O]) Result() (O, error)    { panic("unimplemented") }

// Compensation describes an affected batch.
type Compensation[I, O any] struct {
	Items    []I
	Results  []Outcome[O]
	Err      error
	TimedOut bool
}

// AsyncAccumulator batches concurrent Submit calls (async-accumulator.md).
type AsyncAccumulator[I, O any] struct{}

type BatchOptions[I, O any] struct {
	InputKey   func(I) string
	Compensate func(context.Context, Compensation[I, O]) error
}

func NewAsyncAccumulatorWith[I, O any](batch func(context.Context, []I) ([]Outcome[O], error), maxBatchSize int, interval time.Duration, hooks BatchOptions[I, O], options ...AccumulatorOption) (*AsyncAccumulator[I, O], error) {
	panic("unimplemented")
}

func NewWeightedAsyncAccumulatorWith[I, O any](batch func(context.Context, []I) ([]Outcome[O], error), maxBatchWeight int, weight func(I) int, interval time.Duration, overMax OverMaxPolicy, hooks BatchOptions[I, O], options ...WeightedOption) (*WeightedAsyncAccumulator[I, O], error) {
	panic("unimplemented")
}

func NewAsyncAccumulator[I, O any](batch func(context.Context, []I) ([]Outcome[O], error), maxBatchSize int, interval time.Duration, options ...AccumulatorOption) (*AsyncAccumulator[I, O], error) {
	panic("unimplemented")
}

func (a *AsyncAccumulator[I, O]) Submit(ctx context.Context, input I) (O, error) {
	panic("unimplemented")
}

// Enqueue admits input and returns at once with a receipt; ctx keeps
// governing the item until it settles (async-accumulator.md, GO-012).
func (a *AsyncAccumulator[I, O]) Enqueue(ctx context.Context, input I) (*Receipt[O], error) {
	panic("unimplemented")
}
func (a *AsyncAccumulator[I, O]) Flush(ctx context.Context) error    { panic("unimplemented") }
func (a *AsyncAccumulator[I, O]) Close(mode ShutdownMode)            { panic("unimplemented") }
func (a *AsyncAccumulator[I, O]) Done() <-chan struct{}              { panic("unimplemented") }
func (a *AsyncAccumulator[I, O]) Snapshot() BatchSnapshot            { panic("unimplemented") }
func (a *AsyncAccumulator[I, O]) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// OverMaxPolicy decides what happens to a single overweight item.
type OverMaxPolicy int

const (
	OverMaxReject OverMaxPolicy = iota
	OverMaxRunAlone
)

// WeightedAsyncAccumulator batches by weight (weighted-async-accumulator.md).
type WeightedAsyncAccumulator[I, O any] struct{}

func NewWeightedAsyncAccumulator[I, O any](batch func(context.Context, []I) ([]Outcome[O], error), maxBatchWeight int, weight func(I) int, interval time.Duration, overMax OverMaxPolicy, options ...WeightedOption) (*WeightedAsyncAccumulator[I, O], error) {
	panic("unimplemented")
}

func (a *WeightedAsyncAccumulator[I, O]) Submit(ctx context.Context, input I) (O, error) {
	panic("unimplemented")
}
func (a *WeightedAsyncAccumulator[I, O]) Enqueue(ctx context.Context, input I) (*Receipt[O], error) {
	panic("unimplemented")
}
func (a *WeightedAsyncAccumulator[I, O]) Flush(ctx context.Context) error    { panic("unimplemented") }
func (a *WeightedAsyncAccumulator[I, O]) Close(mode ShutdownMode)            { panic("unimplemented") }
func (a *WeightedAsyncAccumulator[I, O]) Done() <-chan struct{}              { panic("unimplemented") }
func (a *WeightedAsyncAccumulator[I, O]) Snapshot() WeightedSnapshot         { panic("unimplemented") }
func (a *WeightedAsyncAccumulator[I, O]) Subscribe(buffer int) *Subscription { panic("unimplemented") }
