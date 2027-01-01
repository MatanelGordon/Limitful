package limitful

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"
)

// retryPolicy holds the settings that [Retry] and [DeferredRetryQueue] share.
type retryPolicy struct {
	maxAttempts int
	backoff     Backoff
	shouldRetry func(error) bool // nil means the default rule
	onAttempt   func(Attempt)    // nil means none
	priority    RetryPriority
	random      func() float64
	clock       Clock
}

func newRetryPolicy(c *config) (*retryPolicy, error) {
	if c.has("WithDelay") && c.has("WithBackoff") {
		return nil, invalid("WithDelay", "cannot be combined with %s", "WithBackoff")
	}
	p := &retryPolicy{
		maxAttempts: c.attempts,
		backoff:     c.backoff,
		shouldRetry: c.shouldRetry,
		onAttempt:   c.onAttempt,
		priority:    c.retryPriority,
		random:      c.random,
		clock:       c.clock,
	}
	if p.backoff == nil {
		p.backoff = func(Attempt) time.Duration { return c.delay }
	}
	if p.random == nil {
		p.random = rand.Float64
	}
	return p, nil
}

// wait returns after d, or as soon as ctx is done.
func (p *retryPolicy) wait(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	due := make(chan struct{})
	stop := p.clock.AfterFunc(d, func() { close(due) })
	defer stop()
	select {
	case <-due:
	case <-ctx.Done():
	}
}

// goesFirst decides whether the next attempt is admitted ahead of new work.
func (p *retryPolicy) goesFirst() bool {
	switch p.priority {
	case RetryPriorityNone:
		return false
	case RetryPriorityFull:
		return true
	}
	return p.random() < p.priority.chance
}

// retryAttempts is the history of one retried operation.
type retryAttempts struct {
	policy *retryPolicy
	errs   []error // of every attempt so far
	first  bool    // the next attempt goes ahead of new work
}

// context returns the context of the next attempt.
func (r *retryAttempts) context(ctx context.Context) context.Context {
	if !r.first {
		return ctx
	}
	return context.WithValue(ctx, retryPriorityKey{}, true)
}

// failed records a failed attempt. It returns the wait before the next one, or
// the error that ends the operation.
func (r *retryAttempts) failed(ctx context.Context, err error) (wait time.Duration, end error) {
	r.errs = append(r.errs, err)
	calling := "" // the option whose function a panic came from
	panicked := protect(func() error {
		wait, end = r.decide(ctx, err, &calling)
		return nil
	})
	if panicked != nil {
		return 0, &Error{Kind: ErrContractViolation, Cause: r.because(fmt.Errorf("%s: %w", calling, panicked))}
	}
	return wait, end
}

// decide calls the caller's functions, naming each one in calling first.
func (r *retryAttempts) decide(ctx context.Context, err error, calling *string) (wait time.Duration, end error) {
	attempt := Attempt{Number: len(r.errs), Err: err}
	if r.policy.onAttempt != nil {
		*calling = "WithOnAttempt"
		r.policy.onAttempt(attempt)
	}
	rule := retryRuleOf(err)
	if ctx.Err() != nil && rule != retryStopped {
		return 0, r.cancelled(ctx)
	}
	if rule >= retryNever {
		return 0, err
	}
	again := rule == retryByDefault
	if r.policy.shouldRetry != nil {
		*calling = "WithShouldRetry"
		again = r.policy.shouldRetry(err)
	}
	if !again && attempt.Number == 1 {
		return 0, err
	}
	if !again || attempt.Number >= r.policy.maxAttempts {
		return 0, &RetryExhaustedError{Attempts: attempt.Number, errs: r.errs}
	}
	*calling = "WithBackoff"
	wait = r.policy.backoff(attempt)
	*calling = "WithRandom"
	r.first = r.policy.goesFirst()
	return wait, nil
}

// cancelled is the outcome of an operation whose context is done. Once an
// attempt was made the stage is Executing, because it may have had effects.
func (r *retryAttempts) cancelled(ctx context.Context) error {
	stage := Queued
	if len(r.errs) > 0 {
		stage = Executing
	}
	return &Error{Kind: ErrCancelled, Stage: stage, Cause: r.because(context.Cause(ctx))}
}

// because adds the attempts' errors to the reason why the retry stopped early.
func (r *retryAttempts) because(reason error) error {
	if len(r.errs) == 0 {
		return reason
	}
	return &retryStoppedError{reason: reason, attempts: r.errs}
}

// retryStoppedError is the cause of a retry that ended before its time.
type retryStoppedError struct {
	reason   error
	attempts []error
}

func (e *retryStoppedError) Error() string {
	return fmt.Sprintf("%v (failed attempts: %d, last: %v)", e.reason, len(e.attempts), e.attempts[len(e.attempts)-1])
}

func (e *retryStoppedError) Unwrap() []error { return append([]error{e.reason}, e.attempts...) }

// runAttempt calls fn and turns a panic into a task failure.
func runAttempt(ctx context.Context, fn func(context.Context) error) error {
	returned := false
	err := protect(func() error {
		err := fn(ctx)
		returned = true
		return err
	})
	if !returned {
		return &TaskError{Err: err}
	}
	return err
}

// retryRule says whether a failure may be retried. A higher rule wins when an
// error holds several failures.
type retryRule int

const (
	retryByDefault retryRule = iota
	// retryIfAsked means only if WithShouldRetry says so.
	retryIfAsked
	retryNever
	// retryStopped is retryNever for a failure that already reports a
	// cancellation or a panic. It is returned as it is even if the context is
	// done.
	retryStopped
)

// retryRuleOf applies D-250. It looks through task failures, because an
// overloaded or closed controller is the same problem whether the retried
// function called it directly or inside another controller.
func retryRuleOf(err error) retryRule {
	if _, panicked := errors.AsType[*PanicError](err); panicked {
		return retryStopped
	}
	return decisionIn(err)
}

// decisionIn finds the strictest decision by Limitful in err's tree. It does
// not look into the causes of such a decision: an execution timeout whose
// function then reported a cancelled context is still a timeout.
func decisionIn(err error) retryRule {
	switch e := err.(type) { //nolint:errorlint // this is the walk down the tree
	case *Error:
		return max(retryIfAsked, categoryRule(e.Kind))
	case *RetryExhaustedError:
		return retryIfAsked
	case interface{ Unwrap() error }:
		return decisionIn(e.Unwrap())
	case interface{ Unwrap() []error }:
		rule := retryByDefault
		for _, inner := range e.Unwrap() {
			rule = max(rule, decisionIn(inner))
		}
		return rule
	}
	return categoryRule(err)
}

func categoryRule(category error) retryRule {
	switch category {
	case ErrCancelled: //nolint:errorlint // a category is compared, not an error
		return retryStopped
	case ErrClosed, ErrInvalidConfig, ErrInvalidJobOptions:
		return retryNever
	case ErrQueueFull, ErrWaitingRoomFull, ErrDeadlineUnreachable, ErrTimedOut, ErrAlreadyQueued,
		ErrContractViolation, ErrUnmatchedGroup, ErrGroupMatcherFailed, ErrGroupCapacityReached,
		ErrGroupResolutionFailed, ErrInvalidWeight, ErrRetryExhausted:
		return retryIfAsked
	}
	return retryByDefault
}

type retryPriorityKey struct{}

// retryPriorityFrom reports whether ctx belongs to a retry that an admission
// queue puts ahead of new work.
func retryPriorityFrom(ctx context.Context) bool {
	first, _ := ctx.Value(retryPriorityKey{}).(bool)
	return first
}
