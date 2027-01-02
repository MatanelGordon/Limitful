package limitful

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"
)

// Controller decides when a function may run. [Call], [Wrap] and [Map] accept
// any Controller.
type Controller interface {
	// Do runs fn once the controller admits it and returns its outcome: nil,
	// a [*TaskError] when fn fails, or an [*Error] when Limitful refuses,
	// times out or cancels the job.
	Do(ctx context.Context, fn func(context.Context) error) error
}

// JobController is a [Controller] that also accepts per-job options.
type JobController interface {
	Controller
	// DoWith is Do with a copy of job applied to this one submission.
	DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error
}

// JobOptions are the optional settings of one job. The zero value is the
// default for every field. Options are read once, at submission.
type JobOptions struct {
	// ID correlates the job with its events and errors. It is not a
	// deduplication key. An empty ID is replaced by a generated one.
	ID string
	// Priority orders queued jobs: higher starts first, and jobs of equal
	// priority start in submission order. Values outside -5 to 5 count as the
	// nearest bound. Every eighth start goes to the oldest queued job, so a
	// stream of urgent work cannot starve the rest. Priority never bypasses a
	// limit.
	Priority int
	// Cost is the number of throughput credits the job spends when it starts.
	// Nil means one. Concurrency limits reject any explicit cost.
	Cost *int
	// Deadline is the latest acceptable start. The zero time means none.
	Deadline time.Time
}

// ShutdownMode says what Close does with jobs that have not started.
type ShutdownMode int

const (
	// Drain runs every queued job before closing.
	Drain ShutdownMode = iota
	// CancelPending cancels every queued job.
	CancelPending
)

// String returns the mode's stable lower-case name.
func (m ShutdownMode) String() string {
	switch m {
	case Drain:
		return "drain"
	case CancelPending:
		return "cancel-pending"
	}
	return "shutdown-mode(" + strconv.Itoa(int(m)) + ")"
}

// Overflow says what happens to a job that finds the queue full.
type Overflow int

const (
	// Reject refuses the job at once with [ErrQueueFull]. It is the default.
	Reject Overflow = iota
	// Wait lets the caller wait outside the queue, up to [WithMaxWaiting]
	// callers.
	Wait
	// UnboundedWait lets any number of callers wait outside the queue. It
	// gives up the bound on memory.
	UnboundedWait
)

// String returns the policy's stable lower-case name.
func (o Overflow) String() string {
	switch o {
	case Reject:
		return "reject"
	case Wait:
		return "wait"
	case UnboundedWait:
		return "unbounded-wait"
	}
	return "overflow(" + strconv.Itoa(int(o)) + ")"
}

// EstimateKind says how far a [StartEstimate] can be trusted.
type EstimateKind int

const (
	// EstimateComputed follows from the limit alone, with no guess about how
	// long running work takes.
	EstimateComputed EstimateKind = iota
	// EstimateStatistical is derived from past behavior and may be wrong.
	EstimateStatistical
)

// String returns the kind's stable lower-case name.
func (k EstimateKind) String() string {
	switch k {
	case EstimateComputed:
		return "computed"
	case EstimateStatistical:
		return "statistical"
	}
	return "estimate-kind(" + strconv.Itoa(int(k)) + ")"
}

// StartEstimate is when a job submitted now is expected to start. It is advice
// and reserves nothing.
type StartEstimate struct {
	// At is the expected time of the start on the controller's [Clock].
	At time.Time
	// Kind says how far At can be trusted.
	Kind EstimateKind
}

var lastID atomic.Uint64

// nextID returns a process-unique correlation ID such as "job-42".
func nextID(prefix string) string {
	return prefix + "-" + strconv.FormatUint(lastID.Add(1), 10)
}
