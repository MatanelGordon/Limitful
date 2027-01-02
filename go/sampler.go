package limitful

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errSampling        = errors.New("limitful: the previous sample is still running")
	errSamplerTimedOut = &Error{Kind: ErrTimedOut, Cause: errors.New("the sampler ran longer than its timeout")}
)

// sampleCall calls a [WorkerSampler] so that nothing it does can hurt its
// owner: not an error, a panic, a hang or an impossible count. It is for an
// owner with a goroutine that can wait for the answer. A [RateController] has
// none: its sampler is driven by clock callbacks.
type sampleCall struct {
	fn      WorkerSampler
	clock   Clock
	timeout time.Duration

	busy  atomic.Bool
	calls sync.WaitGroup
}

// sample returns the count the function asks for, not yet clamped. Any error
// means there is no valid sample and the current count holds:
//
//   - errSampling: an earlier call has not returned yet, so none was made.
//     This is a skipped tick, not a failure.
//   - ctx's cause, once ctx has ended.
//   - [ErrTimedOut]: the function ran longer than the timeout. Its context is
//     cancelled and its result, whenever it comes, is discarded.
//   - [ErrContractViolation]: the count is negative.
//   - a [*TaskError]: the function failed or panicked.
func (s *sampleCall) sample(ctx context.Context, now WorkerSnapshot) (int, error) {
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	if !s.busy.CompareAndSwap(false, true) {
		return 0, errSampling
	}
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stop := s.clock.AfterFunc(s.timeout, func() { cancel(errSamplerTimedOut) })
	defer stop()

	type result struct {
		count int
		err   error
	}
	results := make(chan result, 1)
	s.calls.Go(func() {
		r := result{err: errGoexit} // replaced unless the function ends this goroutine
		defer func() {
			s.busy.Store(false)
			results <- r
		}()
		r.err = protect(func() (err error) {
			r.count, err = s.fn(ctx, now)
			return err
		})
	})

	var r result
	select {
	case r = <-results:
	case <-ctx.Done():
	}
	switch {
	case ctx.Err() != nil:
		return 0, context.Cause(ctx)
	case r.err != nil:
		return 0, &TaskError{Err: r.err}
	case r.count < 0:
		return 0, &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("the sampler asked for %d workers", r.count)}
	}
	return r.count, nil
}

// wait returns once no call is running. Call it after the last sample.
func (s *sampleCall) wait() { s.calls.Wait() }
