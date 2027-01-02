package limitful

import "context"

// Retry calls fn until it succeeds, fails for good or has used every attempt,
// and returns its value. By default it makes three attempts, 100 ms apart. fn
// runs on the calling goroutine.
//
// Put Retry outside a controller, as in
//
//	Retry(ctx, func(ctx context.Context) (T, error) { return Call(ctx, c, fn) })
//
// so that each attempt is admitted again and no slot is held during a wait. A
// controller also accepts a function that calls Retry. One slot is then held
// for all attempts and the waits between them, and a throughput limit counts
// only the first attempt.
//
// Without [WithShouldRetry], a failure reported by your own function is
// retried, including a dependency's timeout. What Limitful decided is not: a
// refusal, a timeout or an exhausted retry, also when it comes from a
// controller or a retry inside your function. A predicate may choose to retry
// those. Nothing retries a done ctx, a job that Limitful cancelled, a closed
// controller, invalid configuration or a panic.
//
// To bound a single attempt, give the controller [WithExecutionTimeout] and
// accept [ErrTimedOut] in a predicate. A shorter context made inside fn does
// not work with a controller: it reports the end of that context as
// [ErrCancelled], which is never retried.
//
// The error is one of these:
//
//   - an [*Error] of category [ErrCancelled] if ctx is done, whoever noticed it
//     first. Its cause matches the context's error and cause and the error of
//     every attempt. Its stage is [Queued] if fn never ran, and [Executing]
//     otherwise;
//   - the failure exactly as fn returned it, if it is one that nothing retries,
//     or if the first attempt's failure is not to be retried. A failure that
//     nothing retries hides the errors of earlier attempts; [WithOnAttempt]
//     sees them all;
//   - a [*RetryExhaustedError] with the error of every attempt, if the last
//     allowed attempt failed or a later attempt's failure is not to be retried;
//   - a [*TaskError] with a [*PanicError] if fn panicked;
//   - an [*Error] of category [ErrContractViolation] if a function given as an
//     option panicked. Its cause matches the panic and the attempts' errors;
//   - an [*Error] of category [ErrInvalidConfig], before the first attempt.
func Retry[T any](ctx context.Context, fn func(context.Context) (T, error), options ...RetryOption) (T, error) {
	var zero T
	if ctx == nil {
		return zero, invalid("ctx", "must not be nil")
	}
	c, err := resolve(options, RetryOption.retryOption)
	if err != nil {
		return zero, err
	}
	policy, err := newRetryPolicy(c)
	if err != nil {
		return zero, err
	}
	if fn == nil {
		return zero, invalid("fn", "must not be nil")
	}
	attempts := retryAttempts{policy: policy}
	for ctx.Err() == nil {
		var value T
		err := runAttempt(attempts.context(ctx), func(ctx context.Context) (err error) {
			value, err = fn(ctx)
			return err
		})
		if err == nil {
			return value, nil
		}
		wait, end := attempts.failed(ctx, err)
		if end != nil {
			return zero, end
		}
		policy.wait(ctx, wait)
	}
	return zero, attempts.cancelled(ctx)
}

// RetryDo is [Retry] for a function without a value.
func RetryDo(ctx context.Context, fn func(context.Context) error, options ...RetryOption) error {
	if fn == nil {
		return invalid("fn", "must not be nil")
	}
	_, err := Retry(ctx, func(ctx context.Context) (struct{}, error) { return struct{}{}, fn(ctx) }, options...)
	return err
}
