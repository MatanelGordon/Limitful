package limitful

import (
	"context"
	"time"
)

// Attempt is passed to backoff and attempt hooks; Number is one-based.
type Attempt struct {
	Number int
	Err    error
}

// RetryPriority controls readmission priority of retried attempts.
type RetryPriority struct{ p float64 }

var (
	RetryPriorityFull = RetryPriority{p: 1}
	RetryPriorityNone = RetryPriority{p: 0}
)

func RetryPriorityProbabilistic(p float64) RetryPriority { panic("unimplemented") }

// Backoff returns the wait before the next attempt. Attempts and a backoff
// are positional on Retry, RetryDo and NewDeferredRetryQueue (GO-004).
type Backoff func(Attempt) time.Duration

// FixedBackoff waits d before every retry.
func FixedBackoff(d time.Duration) Backoff { panic("unimplemented") }

func ExponentialBackoff(base, maximum time.Duration) Backoff {
	panic("unimplemented")
}

// Retry repeats fn outside any gate (retry-decorator.md).
func Retry[T any](ctx context.Context, fn func(context.Context) (T, error), attempts int, backoff Backoff, options ...RetryOption) (T, error) {
	panic("unimplemented")
}

func RetryDo(ctx context.Context, fn func(context.Context) error, attempts int, backoff Backoff, options ...RetryOption) error {
	panic("unimplemented")
}

// DeferredRetryQueue owns delayed in-memory retries.
type DeferredRetryQueue struct{}

func NewDeferredRetryQueue(terminal func(Event), attempts int, backoff Backoff, options ...DeferredRetryOption) (*DeferredRetryQueue, error) {
	panic("unimplemented")
}

func (q *DeferredRetryQueue) Submit(ctx context.Context, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (q *DeferredRetryQueue) Close(mode ShutdownMode)            { panic("unimplemented") }
func (q *DeferredRetryQueue) Done() <-chan struct{}              { panic("unimplemented") }
func (q *DeferredRetryQueue) Snapshot() RetrySnapshot            { panic("unimplemented") }
func (q *DeferredRetryQueue) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// OutcomeClass is the classifier result (adaptive-capacity-policy.md).
type OutcomeClass int

const (
	Success OutcomeClass = iota
	Throttled
	Overloaded
	TransientFailure
	CallerError
	Ignore
)

// Observation is the normalized policy input.
type Observation struct {
	Nominal, Effective, Minimum, Maximum int
	Queued, Throttled, Overloaded        int
	Utilization, Throughput              float64
	Interval                             time.Duration
	Safe, Fresh                          bool
}

// CapacityProposal is the policy output.
type CapacityProposal struct {
	Target int
	Reason string
}

// AdaptiveCapacityPolicy is a pure function.
type AdaptiveCapacityPolicy func(Observation) CapacityProposal

func DefaultOverclockPolicy() AdaptiveCapacityPolicy { panic("unimplemented") }

// ProbeSnapshot is the atomic probe view (probe.md § Observability).
type ProbeSnapshot[T any] struct {
	Value            T
	HasValue         bool
	IsFresh          bool
	LastSuccessfulAt time.Time
	LastAttemptAt    time.Time
	LastFailure      error
	Generation       uint64
}

// Probe caches the last successful reading.
type Probe[T any] struct{}

func NewProbe[T any](read func(context.Context) (T, error), every time.Duration, options ...ProbeOption) (*Probe[T], error) {
	panic("unimplemented")
}

func (p *Probe[T]) Current() (T, bool)                 { panic("unimplemented") }
func (p *Probe[T]) Changed() <-chan struct{}           { panic("unimplemented") }
func (p *Probe[T]) Snapshot() ProbeSnapshot[T]         { panic("unimplemented") }
func (p *Probe[T]) Close()                             { panic("unimplemented") }
func (p *Probe[T]) Done() <-chan struct{}              { panic("unimplemented") }
func (p *Probe[T]) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// ProbeScheduler is a shared due-time scheduler.
type ProbeScheduler interface {
	probeScheduler()
}

// ProbeFactory owns a shared scheduler.
type ProbeFactory struct{}

func NewProbeFactory(options ...ProbeFactoryOption) (*ProbeFactory, error) {
	panic("unimplemented")
}

func (f *ProbeFactory) Scheduler() ProbeScheduler { panic("unimplemented") }
func (f *ProbeFactory) Close()                    { panic("unimplemented") }
func (f *ProbeFactory) Done() <-chan struct{}     { panic("unimplemented") }
