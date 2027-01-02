package limitful

import "errors"

// Category sentinels (controller.md, grouped/dynamic/weighted pages).
// ErrClosed is its own rejection category and never matches ErrCancelled; a
// queued job cancelled by Close(CancelPending) is ErrCancelled caused by
// ErrClosed (controller.md § Recognize the source, round 2 B1).
var (
	ErrQueueFull             = errors.New("limitful: queue full")
	ErrWaitingRoomFull       = errors.New("limitful: waiting room full")
	ErrDeadlineUnreachable   = errors.New("limitful: deadline unreachable")
	ErrTimedOut              = errors.New("limitful: timed out")
	ErrCancelled             = errors.New("limitful: cancelled")
	ErrAlreadyQueued         = errors.New("limitful: already queued")
	ErrInvalidJobOptions     = errors.New("limitful: invalid job options")
	ErrContractViolation     = errors.New("limitful: contract violation")
	ErrClosed                = errors.New("limitful: closed")
	ErrInvalidConfig         = errors.New("limitful: invalid config")
	ErrUnmatchedGroup        = errors.New("limitful: unmatched group")
	ErrGroupMatcherFailed    = errors.New("limitful: group matcher failed")
	ErrGroupCapacityReached  = errors.New("limitful: group capacity reached")
	ErrGroupResolutionFailed = errors.New("limitful: group resolution failed")
	ErrInvalidWeight         = errors.New("limitful: invalid weight")
	ErrRetryExhausted        = errors.New("limitful: retry exhausted")
)

// Stage names a timeout or cancellation stage.
type Stage string

const (
	PreAdmission Stage = "pre-admission"
	QueueWait    Stage = "queue-wait"
	Execution    Stage = "execution"
	Queued       Stage = "queued"
	Executing    Stage = "executing"
)

// Error is a direct controller failure (controller.md § Recognize the source).
type Error struct {
	Kind  error
	Stage Stage
	JobID string
	Cause error
}

func (e *Error) Error() string        { panic("unimplemented") }
func (e *Error) Is(target error) bool { panic("unimplemented") }
func (e *Error) Unwrap() error        { panic("unimplemented") }

// TaskError wraps the callback's own failure.
type TaskError struct {
	Err error
}

func (e *TaskError) Error() string { panic("unimplemented") }
func (e *TaskError) Unwrap() error { panic("unimplemented") }

// PanicError is a recovered user panic, carried inside a TaskError.
type PanicError struct {
	Value any
	Stack []byte
}

func (e *PanicError) Error() string { panic("unimplemented") }

// RetryExhaustedError aggregates every attempt (retry-decorator.md § Errors
// and outcomes). It matches ErrRetryExhausted and, through Unwrap, every
// attempt's error.
type RetryExhaustedError struct {
	Attempts int
}

func (e *RetryExhaustedError) Error() string        { panic("unimplemented") }
func (e *RetryExhaustedError) Is(target error) bool { panic("unimplemented") }
func (e *RetryExhaustedError) Unwrap() []error      { panic("unimplemented") }
func (e *RetryExhaustedError) Last() error          { panic("unimplemented") }
