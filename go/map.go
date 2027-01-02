package limitful

import (
	"context"
	"fmt"
	"iter"
	"sync"
	"sync/atomic"
)

// MapResult is the outcome of one input of [Map].
type MapResult[I, O any] struct {
	// Input is the input this result belongs to.
	Input I
	// Value is what the function returned, or the zero value if Err is not nil.
	Value O
	// Err is nil or an error of [Call].
	Err error
}

// Map runs fn for every input as a job of c, with at most workers calls at
// once, and yields the results in the order in which they complete. Carry an
// index in I to restore the order of the inputs.
//
// Nothing starts before the returned sequence is ranged over, and every range
// over it starts again. An input is read only when a worker is free for it, and
// a worker is free again once the loop has taken its result. So at most workers
// inputs are in memory, however many there are and however slow the loop is.
//
// Every input that is read yields exactly one result unless the loop stops
// early. A refusal such as [ErrQueueFull] is the result of that input alone.
// When ctx ends, the calls in progress yield [ErrCancelled], and every remaining
// input is still read and yields it too, so a loop that collects errors cannot
// mistake a partial run for a complete one. Break out of the loop if inputs has
// no end.
//
// Leaving the loop early, by break, return or panic, cancels every outstanding
// call. The loop statement finishes once those calls have returned and inputs
// is no longer in use. A function that ignores its context can outlive its
// call; the controller's Close waits for it.
//
// Map reads inputs on another goroutine, one input at a time, and cannot
// interrupt it. An input that can wait, such as a channel, must return when a
// context ends. That context has to end with ctx, and has to be cancelled before
// the loop is left: a deferred cancel runs only after the loop has ended, and
// the loop waits for inputs. The channel example shows how. A panic in the loop
// body skips such a cancel, so it stays stuck until inputs returns.
//
// If inputs panics, the results of the inputs read so far are followed by a last
// one with a zero Input and an [ErrContractViolation] that wraps the
// [*PanicError].
//
// Do not use c inside fn, for a nested Map or any other call: once the outer
// calls hold every slot of c, the inner ones wait for them until ctx ends.
//
// Map panics if workers is less than one. Any nil argument yields a single
// result with [ErrInvalidConfig] and reads no input.
func Map[I, O any](ctx context.Context, c Controller, workers int, inputs iter.Seq[I], fn func(context.Context, I) (O, error)) iter.Seq[MapResult[I, O]] {
	if workers < 1 {
		panic(fmt.Sprintf("limitful: Map needs at least one worker, got %d", workers))
	}
	if err := checkMap(ctx, c, inputs == nil, fn == nil); err != nil {
		return func(yield func(MapResult[I, O]) bool) { yield(MapResult[I, O]{Err: err}) }
	}
	call := Wrap(c, fn)
	return func(yield func(MapResult[I, O]) bool) {
		ctx, cancel := context.WithCancel(ctx)
		results := make(chan MapResult[I, O])
		var left atomic.Bool
		// Deferred, because the loop body may also panic or call runtime.Goexit.
		defer func() {
			left.Store(true)
			cancel()
			for range results {
				// Nobody wants them, but their calls have to end first.
			}
		}()

		var calls sync.WaitGroup
		busy := make(chan struct{}, workers)
		start := func(input I) {
			calls.Go(func() {
				result := MapResult[I, O]{Input: input}
				contain(func() { result.Value, result.Err = call(ctx, input) }, func(failure error) {
					if failure != nil {
						result.Err = &TaskError{Err: failure}
					}
					results <- result
					<-busy
				})
			})
		}
		go contain(func() {
			busy <- struct{}{}
			for input := range inputs {
				if left.Load() {
					return
				}
				start(input)
				busy <- struct{}{} // before the next input is read
				if left.Load() {
					return
				}
			}
		}, func(failure error) {
			calls.Wait()
			if failure != nil {
				results <- MapResult[I, O]{Err: &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("inputs of Map: %w", failure)}}
			}
			close(results)
		})

		for result := range results {
			if !yield(result) {
				return
			}
		}
	}
}

func checkMap(ctx context.Context, c Controller, noInputs, noFunction bool) error {
	if ctx == nil {
		return invalid("ctx", "must not be nil")
	}
	if noInputs {
		return invalid("inputs", "must not be nil")
	}
	return checkCall(c, noFunction)
}

// contain calls do and then done, on a goroutine where no caller could recover
// from what do runs. done receives a [*PanicError] if do panicked, errGoexit if
// it left through runtime.Goexit, and otherwise nil.
func contain(do func(), done func(failure error)) {
	failure := errGoexit
	defer func() { done(failure) }()
	failure = protect(func() error { do(); return nil })
}
