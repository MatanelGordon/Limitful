package limitful

import (
	"errors"
	"fmt"
	"strings"
)

// Error categories. Test for them with [errors.Is]; the concrete error is an
// [*Error] that also says where the job was and what caused the outcome.
var (
	// ErrQueueFull rejects a job because the bounded queue has no room.
	ErrQueueFull = errors.New("limitful: queue full")
	// ErrWaitingRoomFull rejects a job because the queue and the bounded
	// waiting room outside it are both full.
	ErrWaitingRoomFull = errors.New("limitful: waiting room full")
	// ErrDeadlineUnreachable rejects a job that provably cannot start by its
	// [JobOptions] Deadline.
	ErrDeadlineUnreachable = errors.New("limitful: deadline unreachable")
	// ErrTimedOut reports that one of the owner's own timers expired, or that
	// the [JobOptions] Deadline of a job passed while it waited, in the queue or
	// outside it. The [Error] Stage says where.
	ErrTimedOut = errors.New("limitful: timed out")
	// ErrCancelled reports that the caller, or a shutdown, stopped the job. The
	// cause is the caller's context error, or [ErrClosed] for a shutdown. Check
	// it before ErrClosed to tell a job that was stopped from one that was
	// never accepted.
	ErrCancelled = errors.New("limitful: cancelled")
	// ErrAlreadyQueued rejects a job whose deduplication key is already queued.
	ErrAlreadyQueued = errors.New("limitful: already queued")
	// ErrInvalidJobOptions rejects a job whose [JobOptions] can never be met.
	ErrInvalidJobOptions = errors.New("limitful: invalid job options")
	// ErrContractViolation reports that a function supplied by the caller
	// returned something its contract forbids, or that a key function, a retry
	// option or the inputs of [Map] panicked. A job that panics is a
	// [*TaskError] instead.
	ErrContractViolation = errors.New("limitful: contract violation")
	// ErrClosed rejects a job submitted after shutdown began. That rejection
	// never matches [ErrCancelled]. An accepted job that the shutdown stopped,
	// queued or running, matches both: it is an ErrCancelled caused by ErrClosed.
	ErrClosed = errors.New("limitful: closed")
	// ErrInvalidConfig reports a setting a constructor refused. The message
	// names the setting.
	ErrInvalidConfig = errors.New("limitful: invalid config")
	// ErrUnmatchedGroup rejects an input that no static group accepts.
	ErrUnmatchedGroup = errors.New("limitful: unmatched group")
	// ErrGroupMatcherFailed reports that a static group's predicate panicked.
	ErrGroupMatcherFailed = errors.New("limitful: group matcher failed")
	// ErrGroupCapacityReached rejects a new key because every tracked group is
	// busy and the group limit is reached.
	ErrGroupCapacityReached = errors.New("limitful: group capacity reached")
	// ErrGroupResolutionFailed reports that a dynamic group's key or policy
	// could not be resolved.
	ErrGroupResolutionFailed = errors.New("limitful: group resolution failed")
	// ErrInvalidWeight rejects an item whose weight can never be batched.
	ErrInvalidWeight = errors.New("limitful: invalid weight")
	// ErrRetryExhausted reports that every attempt failed. The concrete error
	// is a [*RetryExhaustedError].
	ErrRetryExhausted = errors.New("limitful: retry exhausted")
)

// Stage names the point in a job's life where a timeout or a cancellation
// happened.
type Stage string

const (
	// PreAdmission is the time spent outside a full queue.
	PreAdmission Stage = "pre-admission"
	// QueueWait is the stage of a queue-wait timeout.
	QueueWait Stage = "queue-wait"
	// Queued is the stage of a cancellation before the work started.
	Queued Stage = "queued"
	// Execution is the stage of an execution timeout.
	Execution Stage = "execution"
	// Executing is the stage of a cancellation after the work started. The
	// function may still be running, or be about to be called with a context
	// that has already ended. It is always called exactly once, so the caller
	// may wait for it.
	Executing Stage = "executing"
)

// String returns the stage's stable lower-case name.
func (s Stage) String() string { return string(s) }

// Error is a refusal, timeout or cancellation decided by Limitful itself. A
// failure of the caller's own function is a [*TaskError] instead.
type Error struct {
	// Kind is the category, one of the Err variables of this package.
	Kind error
	// Stage is where a timeout or cancellation happened, or empty.
	Stage Stage
	// JobID is the job's correlation ID, or empty.
	JobID string
	// Cause is what led to the outcome, or nil.
	Cause error
}

// Error describes the category, the stage, the job and the cause.
func (e *Error) Error() string {
	var text strings.Builder
	if e.Kind == nil {
		text.WriteString("limitful: error")
	} else {
		text.WriteString(e.Kind.Error())
	}
	if e.Stage != "" {
		text.WriteString(" at " + string(e.Stage))
	}
	if e.JobID != "" {
		text.WriteString(" (" + e.JobID + ")")
	}
	if e.Cause != nil {
		text.WriteString(": " + e.Cause.Error())
	}
	return text.String()
}

// Is reports whether target is the error's category.
func (e *Error) Is(target error) bool { return e.Kind != nil && target == e.Kind }

// Unwrap returns the cause.
func (e *Error) Unwrap() error { return e.Cause }

// TaskError carries the failure of the caller's own function, so that it is
// never confused with a refusal by Limitful.
type TaskError struct {
	// Err is the error the function returned, or a [*PanicError].
	Err error
}

// Error describes the function's failure.
func (e *TaskError) Error() string { return fmt.Sprintf("limitful: task failed: %v", e.Err) }

// Unwrap returns the function's own error.
func (e *TaskError) Unwrap() error { return e.Err }

// PanicError is a panic recovered from a function supplied by the caller.
type PanicError struct {
	// Value is the value passed to panic.
	Value any
	// Stack is the stack trace of the panicking goroutine. Everyone who gets the
	// error shares it, so do not change it.
	Stack []byte
}

// Error describes the panic value without the stack.
func (e *PanicError) Error() string { return fmt.Sprintf("panic: %v", e.Value) }

// RetryExhaustedError reports that every attempt failed. It matches
// [ErrRetryExhausted] and, through Unwrap, the error of every attempt.
type RetryExhaustedError struct {
	// Attempts is the number of attempts made, the first one included.
	Attempts int

	errs []error
}

// Error describes the number of attempts and the last failure.
func (e *RetryExhaustedError) Error() string {
	if last := e.Last(); last != nil {
		return fmt.Sprintf("limitful: retry exhausted after %d attempts: %v", e.Attempts, last)
	}
	return fmt.Sprintf("limitful: retry exhausted after %d attempts", e.Attempts)
}

// Is reports whether target is [ErrRetryExhausted].
func (e *RetryExhaustedError) Is(target error) bool { return target == ErrRetryExhausted }

// Unwrap returns the error of every attempt, in order. The slice is a copy.
func (e *RetryExhaustedError) Unwrap() []error { return append([]error(nil), e.errs...) }

// Last returns the error of the last attempt.
func (e *RetryExhaustedError) Last() error {
	if len(e.errs) == 0 {
		return nil
	}
	return e.errs[len(e.errs)-1]
}
