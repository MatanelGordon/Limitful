package limitful_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// categories are all error categories of the package.
var categories = []error{
	limitful.ErrQueueFull, limitful.ErrWaitingRoomFull, limitful.ErrDeadlineUnreachable, limitful.ErrTimedOut,
	limitful.ErrCancelled, limitful.ErrAlreadyQueued, limitful.ErrInvalidJobOptions, limitful.ErrContractViolation,
	limitful.ErrClosed, limitful.ErrInvalidConfig, limitful.ErrUnmatchedGroup, limitful.ErrGroupMatcherFailed,
	limitful.ErrGroupCapacityReached, limitful.ErrGroupResolutionFailed, limitful.ErrInvalidWeight,
	limitful.ErrRetryExhausted,
}

// ER-001: every expected outcome arrives as a returned error.
// ER-003: each one is of its own category and of no other, and a task failure
// is of none.
// ER-006, the Go half: this table is the category of each outcome.
func TestOutcomesAreDistinguishable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type controller = *limitful.RateController
		occupy := func(c controller) {
			running := hold(t.Context(), c)
			time.AfterFunc(time.Second, func() { running.finish(nil) })
		}
		keyed := func(c controller, key func(int) string) func(context.Context, int) error {
			return limitful.WrapDo(c, func(context.Context, int) error { return nil }, limitful.WithDeduplicateBy(key))
		}
		for _, test := range []struct {
			name    string
			options []limitful.RateOption
			outcome func(controller) error
			want    error // nil for a task failure
		}{
			{"queue full", []limitful.RateOption{limitful.WithMaxQueued(1)}, func(c controller) error {
				occupy(c)
				submit(t.Context(), c, nothing)
				synctest.Wait()
				return c.Do(t.Context(), mustNotRun(t))
			}, limitful.ErrQueueFull},
			{"waiting room full", []limitful.RateOption{
				limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1),
			}, func(c controller) error {
				occupy(c)
				submit(t.Context(), c, nothing)
				submit(t.Context(), c, nothing)
				synctest.Wait()
				return c.Do(t.Context(), mustNotRun(t))
			}, limitful.ErrWaitingRoomFull},
			{"queue-wait timeout", []limitful.RateOption{limitful.WithQueueWaitTimeout(time.Millisecond)},
				func(c controller) error {
					occupy(c)
					return c.Do(t.Context(), mustNotRun(t))
				}, limitful.ErrTimedOut},
			{"execution timeout", []limitful.RateOption{limitful.WithExecutionTimeout(time.Millisecond)},
				func(c controller) error {
					return c.Do(t.Context(), func(work context.Context) error { <-work.Done(); return work.Err() })
				}, limitful.ErrTimedOut},
			{"cancelled", nil, func(c controller) error {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return c.Do(ctx, mustNotRun(t))
			}, limitful.ErrCancelled},
			{"already queued", nil, func(c controller) error {
				occupy(c)
				call := keyed(c, func(int) string { return "same" })
				go func() { _ = call(t.Context(), 1) }()
				synctest.Wait()
				return call(t.Context(), 2)
			}, limitful.ErrAlreadyQueued},
			{"invalid cost", nil, func(c controller) error {
				return c.DoWith(t.Context(), limitful.JobOptions{Cost: new(-1)}, mustNotRun(t))
			}, limitful.ErrInvalidJobOptions},
			{"invalid weight", nil, func(controller) error {
				a, err := limitful.NewWeightedAsyncAccumulator(
					func(context.Context, []int) ([]limitful.Outcome[int], error) {
						t.Error("an invalid item ran")
						return nil, nil
					},
					10, func(int) int { return -1 }, time.Second, limitful.OverMaxReject)
				if err != nil {
					return err
				}
				defer a.Close(limitful.Drain)
				_, err = a.Submit(t.Context(), 1)
				return err
			}, limitful.ErrInvalidWeight},
			{"contract violation", nil, func(c controller) error {
				return keyed(c, func(int) string { panic("key") })(t.Context(), 1)
			}, limitful.ErrContractViolation},
			{"deadline unreachable", nil, func(c controller) error {
				return c.DoWith(t.Context(), limitful.JobOptions{Deadline: time.Now().Add(-1)}, mustNotRun(t))
			}, limitful.ErrDeadlineUnreachable},
			{"closed", nil, func(c controller) error {
				c.Close(limitful.Drain)
				return c.Do(t.Context(), mustNotRun(t))
			}, limitful.ErrClosed},
			{"invalid config", nil, func(c controller) error { return c.Do(t.Context(), nil) }, limitful.ErrInvalidConfig},
			{"task failure", nil, func(c controller) error {
				return c.Do(t.Context(), func(context.Context) error { return errors.New("declined") })
			}, nil},
			{"task panic", nil, func(c controller) error {
				return c.Do(t.Context(), func(context.Context) error { panic("boom") })
			}, nil},
		} {
			c := newRate(t, 1, test.options...)
			err := test.outcome(c)
			if err == nil {
				t.Errorf("%s: no error", test.name)
			}
			for _, category := range categories {
				if got := errors.Is(err, category); got != (category == test.want) {
					t.Errorf("%s: %v matches %v: %v", test.name, err, category, got)
				}
			}
			if _, isTask := errors.AsType[*limitful.TaskError](err); isTask != (test.want == nil) {
				t.Errorf("%s: %T is a task failure: %v", test.name, err, isTask)
			}
			c.Close(limitful.Drain)
		}
	})
}
