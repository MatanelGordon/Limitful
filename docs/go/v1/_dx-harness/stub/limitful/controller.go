// Package limitful is a type-only stub of the API documented in docs/go/v1.
// Every body panics; the harness only type-checks documentation examples.
package limitful

import (
	"context"
	"time"
)

// Controller is the small interface accepted by Call, Wrap and adapters
// (controller.md § intro).
type Controller interface {
	Do(ctx context.Context, fn func(context.Context) error) error
}

type JobController interface {
	Controller
	DoWith(context.Context, JobOptions, func(context.Context) error) error
}

func CallWith[T any](ctx context.Context, c JobController, job JobOptions, fn func(context.Context) (T, error)) (T, error) {
	panic("unimplemented")
}

func WrapDo[I any](c Controller, fn func(context.Context, I) error, options ...WrapOption[I]) func(context.Context, I) error {
	panic("unimplemented")
}

// Named returns a borrowed view of c whose jobs carry name as Event.TaskName
// (controller.md § Name an operation, GO-019). It is the Go shape of the
// contract's per-wrapper name: wrap the view, or call Do on it directly.
func Named(c JobController, name string) JobController {
	panic("unimplemented")
}

// Call runs fn under c and returns its value (README, controller.md).
func Call[T any](ctx context.Context, c Controller, fn func(context.Context) (T, error)) (T, error) {
	panic("unimplemented")
}

// WrapOption configures Wrap. controller.md documents WithDeduplicateBy
// as the only option ("WithDeduplicateBy on Wrap | func(I) string").
type WrapOption[I any] interface {
	wrapOption(I)
}

type dedupOption[I any] struct{}

func (dedupOption[I]) wrapOption(I) {}

// WithDeduplicateBy rejects queued duplicates of the same key with ErrAlreadyQueued.
func WithDeduplicateBy[I any](key func(I) string) WrapOption[I] {
	panic("unimplemented")
}

// Wrap binds fn to c, preserving the func(context.Context, I) (O, error) shape.
func Wrap[I, O any](c Controller, fn func(context.Context, I) (O, error), options ...WrapOption[I]) func(context.Context, I) (O, error) {
	panic("unimplemented")
}

// JobOptions is the per-call envelope (controller.md § Per-call settings).
type JobOptions struct {
	ID       string
	Priority int
	Cost     *int
	Deadline time.Time
}

// EstimateKind distinguishes computed and statistical estimates.
type EstimateKind int

const (
	EstimateComputed EstimateKind = iota
	EstimateStatistical
)

// StartEstimate is returned by EstimatedStartAt.
type StartEstimate struct {
	At   time.Time
	Kind EstimateKind
}

// ShutdownMode selects Close behavior.
type ShutdownMode int

const (
	Drain ShutdownMode = iota
	CancelPending
)

// Overflow is the outer overflow policy for WithOverflow.
type Overflow int

const (
	Reject Overflow = iota
	Wait
	UnboundedWait
)

// Clock is the public time seam (testing.md § Own the time source).
type Clock interface {
	Now() time.Time
	AfterFunc(d time.Duration, fn func()) (stop func() bool)
}

// GroupSnapshot is one entry of GroupedSnapshot.Groups.
type GroupSnapshot struct {
	InFlight   int
	Allocation int
}

type QueueSnapshot struct {
	InFlight   int
	Queued     int
	Waiting    int
	QueuedCost int
}

type CapacitySnapshot struct {
	Nominal   int
	Effective int
	Minimum   int
	Maximum   int
	Reason    string
}

type WorkerSnapshot struct {
	CapacitySnapshot
	Workers        int
	DesiredWorkers int
}

type RateSnapshot struct {
	QueueSnapshot
	WorkerSnapshot
}

type ThroughputSnapshot struct {
	QueueSnapshot
	CapacitySnapshot
}

type GroupedSnapshot struct {
	QueueSnapshot
	Groups map[string]GroupSnapshot
}

type DynamicSnapshot struct {
	QueueSnapshot
	ActiveGroups int
}

type BatchSnapshot struct {
	QueueSnapshot
	BatchSize       int
	InFlightBatches int
}

type WeightedSnapshot struct {
	BatchSnapshot
	QueuedWeight int
}

type RetrySnapshot struct {
	Attempts int
	Delayed  int
}

type ProviderSnapshot struct {
	LiveInstances int
	Degraded      bool
	LocalShare    int
	Reconciling   bool
}

// Subscription is returned by Subscribe (observability.md).
type Subscription struct {
	Events <-chan Event
}

// Stop is idempotent.
func (s *Subscription) Stop() { panic("unimplemented") }

// Dropped counts events discarded because Events was full (GO-010, D-242).
func (s *Subscription) Dropped() uint64 { panic("unimplemented") }
