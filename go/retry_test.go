package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

var errRetryOffline = errors.New("offline")

// failing returns a function that counts its calls and always fails with err.
func failing(calls *int, err error) func(context.Context) error {
	return func(context.Context) error {
		*calls++
		return err
	}
}

// RD-001: three attempts mean three executions in total.
// RD-004: without a predicate every ordinary failure is retried.
// RD-005: a fixed delay needs no predicate.
// RD-010: the final error holds the error of every attempt.
func TestRetryRunsOutOfAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var causes []error
		value, err := limitful.Retry(t.Context(), func(context.Context) (int, error) {
			causes = append(causes, fmt.Errorf("attempt %d", len(causes)+1))
			return 42, causes[len(causes)-1]
		}, limitful.WithAttempts(3), limitful.WithDelay(time.Minute))

		exhausted, ok := errors.AsType[*limitful.RetryExhaustedError](err)
		if !ok || !errors.Is(err, limitful.ErrRetryExhausted) {
			t.Fatalf("got %v", err)
		}
		if exhausted.Attempts != 3 || !slices.Equal(exhausted.Unwrap(), causes) || len(causes) != 3 {
			t.Errorf("attempts %d, errors %v, want %v", exhausted.Attempts, exhausted.Unwrap(), causes)
		}
		if waited := time.Since(start); waited != 2*time.Minute {
			t.Errorf("waited %v, want two delays", waited)
		}
		if value != 0 {
			t.Errorf("value %d returned with an error", value)
		}
	})
}

// D-249: three attempts, 100 ms apart, without jitter.
func TestRetryDefaults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var at []time.Duration
		err := limitful.RetryDo(t.Context(), func(context.Context) error {
			at = append(at, time.Since(start))
			return errRetryOffline
		})
		want := []time.Duration{0, 100 * time.Millisecond, 200 * time.Millisecond}
		if !slices.Equal(at, want) || !errors.Is(err, limitful.ErrRetryExhausted) {
			t.Errorf("attempts at %v, want %v, error %v", at, want, err)
		}
	})
}

// RD-002: a single attempt never waits.
func TestRetryWithOneAttempt(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0)) // a wait would hang
	calls := 0
	err := limitful.RetryDo(t.Context(), failing(&calls, errRetryOffline),
		limitful.WithAttempts(1), limitful.WithClock(clock))
	if calls != 1 || !errors.Is(err, limitful.ErrRetryExhausted) || !errors.Is(err, errRetryOffline) {
		t.Errorf("calls %d, error %v", calls, err)
	}
}

// RD-003: success on the first attempt runs no hook and no wait.
func TestRetrySucceedsAtOnce(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	value, err := limitful.Retry(t.Context(), func(context.Context) (string, error) { return "ok", nil },
		limitful.WithClock(clock),
		limitful.WithOnAttempt(func(a limitful.Attempt) { t.Errorf("hook ran for %+v", a) }),
		limitful.WithShouldRetry(func(err error) bool { t.Errorf("predicate ran for %v", err); return true }))
	if value != "ok" || err != nil || clock.Pending() != 0 {
		t.Errorf("got %q, %v", value, err)
	}
}

func TestRetryReturnsTheEventualValue(t *testing.T) {
	calls := 0
	value, err := limitful.Retry(t.Context(), func(context.Context) (int, error) {
		if calls++; calls < 3 {
			return -1, errRetryOffline
		}
		return calls, nil
	}, limitful.WithDelay(0))
	if value != 3 || err != nil {
		t.Errorf("got %d, %v", value, err)
	}
}

// RD-006: cancellation during an attempt is terminal.
// RD-008: a predicate that accepts everything cannot change that.
func TestCancellationDuringAnAttemptEndsTheRetry(t *testing.T) {
	stop := errors.New("user left")
	for name, failure := range map[string]error{
		"context error":  context.Canceled,
		"ordinary error": errRetryOffline,
		"queue full":     &limitful.Error{Kind: limitful.ErrQueueFull},
		"closed":         limitful.ErrClosed,
		"gate's report":  &limitful.Error{Kind: limitful.ErrCancelled, Stage: limitful.Queued, Cause: stop},
		"panic":          &limitful.TaskError{Err: &limitful.PanicError{Value: "boom"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			calls := 0
			err := limitful.RetryDo(ctx, func(context.Context) error {
				calls++
				cancel(stop)
				return failure
			}, limitful.WithShouldRetry(func(error) bool { t.Error("predicate was consulted"); return true }))
			e, ok := errors.AsType[*limitful.Error](err)
			if calls != 1 || !ok || e.Kind != limitful.ErrCancelled || e.Stage != limitful.Executing {
				t.Fatalf("calls %d, error %v", calls, err)
			}
			if !errors.Is(err, stop) || !errors.Is(err, failure) {
				t.Errorf("%v lost the cause or the attempt's error", err)
			}
		})
	}
}

// Whoever notices the cancellation first, the earlier errors stay reachable.
func TestACancellationKeepsEveryAttempt(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	for name, second := range map[string]func(context.Context) error{
		"gate":     func(ctx context.Context) error { return c.Do(ctx, mustNotRun(t)) },
		"function": func(context.Context) error { return errors.New("second") },
	} {
		ctx, cancel := context.WithCancel(t.Context())
		calls := 0
		err := limitful.RetryDo(ctx, func(ctx context.Context) error {
			if calls++; calls == 1 {
				return errRetryOffline
			}
			cancel()
			return second(ctx)
		}, limitful.WithDelay(0))
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
		if !errors.Is(err, errRetryOffline) || !strings.Contains(err.Error(), "failed attempts: 2") {
			t.Errorf("%s noticed: %v", name, err)
		}
	}
}

// A failure that is never retried is returned as it is on any attempt.
func TestALaterTerminalErrorIsUnchanged(t *testing.T) {
	closed := &limitful.Error{Kind: limitful.ErrClosed}
	calls := 0
	err := limitful.RetryDo(t.Context(), func(context.Context) error {
		if calls++; calls == 1 {
			return errRetryOffline
		}
		return closed
	}, limitful.WithDelay(0))
	if calls != 2 || err != error(closed) {
		t.Errorf("calls %d, error %v", calls, err)
	}
}

// RD-007: cancellation during the wait ends it at once.
func TestCancellationDuringTheWaitEndsTheRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		calls := 0
		err := limitful.RetryDo(ctx, failing(&calls, errRetryOffline), limitful.WithDelay(time.Hour),
			limitful.WithShouldRetry(func(error) bool { return true }))
		e, ok := errors.AsType[*limitful.Error](err)
		if calls != 1 || !ok || e.Kind != limitful.ErrCancelled || e.Stage != limitful.Executing {
			t.Fatalf("calls %d, error %v", calls, err)
		}
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errRetryOffline) {
			t.Errorf("%v lost the cause or the attempt's error", err)
		}
		const want = "limitful: cancelled at executing: context deadline exceeded (failed attempts: 1, last: offline)"
		if err.Error() != want {
			t.Errorf("got %q, want %q", err, want)
		}
		if waited := time.Since(start); waited != time.Second {
			t.Errorf("returned after %v", waited)
		}
	})
}

func TestACancelledWaitLeavesNoTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- limitful.RetryDo(ctx, alwaysOffline, limitful.WithClock(clock)) }()
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Fatalf("%d timers during the wait", n)
		}
		cancel()
		if err := <-done; !errors.Is(err, limitful.ErrCancelled) || clock.Pending() != 0 {
			t.Errorf("%d timers left, error %v", clock.Pending(), err)
		}
	})
}

func TestRetryWithADoneContextNeverRuns(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	calls := 0
	err := limitful.RetryDo(ctx, failing(&calls, nil))
	e, ok := errors.AsType[*limitful.Error](err)
	if calls != 0 || !ok || e.Kind != limitful.ErrCancelled || e.Stage != limitful.Queued || e.Cause != context.Canceled {
		t.Errorf("calls %d, error %v", calls, err)
	}
}

// D-250: what is retried by default, what a predicate may add, and what it may
// not.
func TestWhichFailuresAreRetried(t *testing.T) {
	refusal := func(kind error) error { return &limitful.Error{Kind: kind} }
	task := func(err error) error { return &limitful.TaskError{Err: err} }
	nested := limitful.RetryDo(t.Context(), func(context.Context) error { return errRetryOffline }, limitful.WithAttempts(1))

	const byDefault, onRequest, never = "by default", "on request", "never"
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{"bare error", errRetryOffline, byDefault},
		{"task error", task(errRetryOffline), byDefault},
		{"wrapped task error", fmt.Errorf("charge: %w", task(errRetryOffline)), byDefault},
		{"dependency timeout", task(context.DeadlineExceeded), byDefault},
		{"dependency cancellation", context.Canceled, byDefault},
		{"joined task errors", errors.Join(errRetryOffline, task(errRetryOffline)), byDefault},

		{"queue full", refusal(limitful.ErrQueueFull), onRequest},
		{"bare category", fmt.Errorf("gate: %w", limitful.ErrQueueFull), onRequest},
		{"waiting room full", refusal(limitful.ErrWaitingRoomFull), onRequest},
		{"deadline unreachable", refusal(limitful.ErrDeadlineUnreachable), onRequest},
		{"group capacity", refusal(limitful.ErrGroupCapacityReached), onRequest},
		{"already queued", refusal(limitful.ErrAlreadyQueued), onRequest},
		{"unknown category", refusal(nil), onRequest},
		{"queue-wait timeout", &limitful.Error{Kind: limitful.ErrTimedOut, Stage: limitful.QueueWait}, onRequest},
		{"execution timeout", &limitful.Error{Kind: limitful.ErrTimedOut, Stage: limitful.Execution,
			Cause: refusal(limitful.ErrCancelled)}, onRequest},
		{"nested gate's refusal", task(fmt.Errorf("lookup: %w", refusal(limitful.ErrQueueFull))), onRequest},
		{"nested retry", nested, onRequest},
		{"nested retry in a task", task(nested), onRequest},
		{"refusal joined with a failure", errors.Join(errRetryOffline, refusal(limitful.ErrQueueFull)), onRequest},

		{"cancelled job", &limitful.Error{Kind: limitful.ErrCancelled, Stage: limitful.Queued}, never},
		{"nested gate's cancellation", task(refusal(limitful.ErrCancelled)), never},
		{"closed controller", fmt.Errorf("gate: %w", refusal(limitful.ErrClosed)), never},
		{"nested gate is closed", task(refusal(limitful.ErrClosed)), never},
		{"invalid configuration", refusal(limitful.ErrInvalidConfig), never},
		{"invalid job options", refusal(limitful.ErrInvalidJobOptions), never},
		{"panic in a task", task(&limitful.PanicError{Value: "boom"}), never},
		{"panic after a timeout", &limitful.Error{Kind: limitful.ErrTimedOut, Stage: limitful.Execution,
			Cause: &limitful.PanicError{Value: "boom"}}, never},
	} {
		t.Run(test.name, func(t *testing.T) {
			var plain, asked, consulted int
			err := limitful.RetryDo(t.Context(), failing(&plain, test.err), limitful.WithAttempts(2), limitful.WithDelay(0))
			_ = limitful.RetryDo(t.Context(), failing(&asked, test.err), limitful.WithAttempts(2), limitful.WithDelay(0),
				limitful.WithShouldRetry(func(error) bool { consulted++; return true }))
			got := never
			switch {
			case plain == 2:
				got = byDefault
			case asked == 2:
				got = onRequest
			}
			if got != test.want {
				t.Errorf("retried %s, want %s", got, test.want)
			}
			if plain == 1 && err != test.err {
				t.Errorf("got %v, want the failure unchanged", err)
			}
			if test.want == never && consulted != 0 {
				t.Error("the predicate was consulted")
			}
		})
	}
}

// RD-009: a predicate that declines stops with the errors gathered so far.
func TestPredicateDeclines(t *testing.T) {
	declined := errors.New("declined")
	t.Run("first attempt", func(t *testing.T) {
		calls := 0
		err := limitful.RetryDo(t.Context(), failing(&calls, declined),
			limitful.WithShouldRetry(func(err error) bool { return !errors.Is(err, declined) }))
		if calls != 1 || err != declined {
			t.Errorf("calls %d, error %v", calls, err)
		}
	})
	t.Run("later attempt", func(t *testing.T) {
		failures := []error{errRetryOffline, declined, nil}
		calls := 0
		err := limitful.RetryDo(t.Context(), func(context.Context) error {
			calls++
			return failures[calls-1]
		}, limitful.WithDelay(0), limitful.WithShouldRetry(func(err error) bool { return err != declined }))
		exhausted, ok := errors.AsType[*limitful.RetryExhaustedError](err)
		if calls != 2 || !ok || exhausted.Attempts != 2 || !slices.Equal(exhausted.Unwrap(), failures[:2]) {
			t.Errorf("calls %d, error %v", calls, err)
		}
	})
}

// RD-011: the backoff receives the attempt and its error, and only when
// another attempt follows.
// RD-012: the hook runs once per failed attempt with its number and error.
func TestBackoffAndHookReceiveTheAttempt(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, second, third := errors.New("1"), errors.New("2"), errors.New("3")
		failures := []error{first, second, third}
		var hooked, backedOff []limitful.Attempt
		start, calls := time.Now(), 0
		_ = limitful.RetryDo(t.Context(), func(context.Context) error {
			calls++
			return failures[calls-1]
		}, limitful.WithBackoff(func(a limitful.Attempt) time.Duration {
			backedOff = append(backedOff, a)
			return time.Duration(a.Number) * time.Second
		}), limitful.WithOnAttempt(func(a limitful.Attempt) { hooked = append(hooked, a) }))

		want := []limitful.Attempt{{Number: 1, Err: first}, {Number: 2, Err: second}, {Number: 3, Err: third}}
		if !slices.Equal(hooked, want) {
			t.Errorf("hook got %v", hooked)
		}
		if !slices.Equal(backedOff, want[:2]) {
			t.Errorf("backoff got %v", backedOff)
		}
		if waited := time.Since(start); waited != 3*time.Second {
			t.Errorf("waited %v", waited)
		}
	})
}

func TestANegativeBackoffMeansNoWait(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	calls := 0
	_ = limitful.RetryDo(t.Context(), failing(&calls, errRetryOffline), limitful.WithClock(clock),
		limitful.WithBackoff(func(limitful.Attempt) time.Duration { return -time.Hour }))
	if calls != 3 {
		t.Errorf("calls %d", calls)
	}
}

func TestRetryWaitsOnTheGivenClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		calls := 0
		done := make(chan error, 1)
		go func() {
			done <- limitful.RetryDo(t.Context(), failing(&calls, errRetryOffline),
				limitful.WithAttempts(2), limitful.WithDelay(time.Second), limitful.WithClock(clock))
		}()
		synctest.Wait()
		clock.Advance(time.Second - 1)
		synctest.Wait()
		if calls != 1 {
			t.Fatalf("retried before the delay: %d calls", calls)
		}
		clock.Advance(1)
		if err := <-done; calls != 2 || !errors.Is(err, limitful.ErrRetryExhausted) {
			t.Errorf("calls %d, error %v", calls, err)
		}
	})
}

// RD-013: no slot is held during the wait.
// RD-014: every attempt is admitted again.
func TestEveryAttemptTakesItsOwnSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		seen := &recorder{}
		c := newRate(t, 1, limitful.WithObserver(seen.observe))
		defer c.Close(limitful.Drain)
		done := make(chan error, 1)
		go func() {
			done <- limitful.RetryDo(t.Context(), func(ctx context.Context) error { return c.Do(ctx, alwaysOffline) },
				limitful.WithDelay(time.Minute), limitful.WithClock(clock))
		}()
		for want := 1; want <= 2; want++ {
			synctest.Wait() // the retry is now in its wait
			if n := c.Snapshot().InFlight; n != 0 {
				t.Fatalf("%d in flight during the wait", n)
			}
			if n := len(seen.of(limitful.ItemComplete)); n != want {
				t.Fatalf("%d jobs, want %d", n, want)
			}
			clock.Advance(time.Minute)
		}
		if err := <-done; !errors.Is(err, limitful.ErrRetryExhausted) || len(seen.of(limitful.ItemComplete)) != 3 {
			t.Errorf("error %v", err)
		}
	})
}

// D-261: the other way round is accepted too, and holds one slot throughout.
func TestARetryInsideAControllerHoldsOneSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		seen := &recorder{}
		c := newRate(t, 1, limitful.WithObserver(seen.observe))
		defer c.Close(limitful.Drain)
		done := submit(t.Context(), c, func(ctx context.Context) error {
			return limitful.RetryDo(ctx, alwaysOffline, limitful.WithDelay(time.Minute), limitful.WithClock(clock))
		})
		for range 2 {
			synctest.Wait()
			if n := c.Snapshot().InFlight; n != 1 {
				t.Errorf("%d in flight during the wait, want 1", n)
			}
			clock.Advance(time.Minute)
		}
		err := <-done
		if _, ok := err.(*limitful.TaskError); !ok || !errors.Is(err, limitful.ErrRetryExhausted) {
			t.Errorf("got %v", err)
		}
		if n := len(seen.of(limitful.ItemComplete)); n != 1 {
			t.Errorf("%d jobs, want 1", n)
		}
	})
}

// D-016: where a retry goes in the queue of a busy controller, behind three
// jobs of the highest priority or ahead of them.
func TestRetryPriorityInAQueue(t *testing.T) {
	for _, test := range []struct {
		name    string
		options []limitful.RetryOption
		first   bool
	}{
		{"default", nil, false},
		{"none", []limitful.RetryOption{limitful.WithRetryPriority(limitful.RetryPriorityNone)}, false},
		{"full", []limitful.RetryOption{limitful.WithRetryPriority(limitful.RetryPriorityFull)}, true},
		{"drawn", []limitful.RetryOption{limitful.WithRetryPriority(limitful.RetryPriorityProbabilistic(0.5)),
			limitful.WithRandom(func() float64 { return 0.49 })}, true},
		{"not drawn", []limitful.RetryOption{limitful.WithRetryPriority(limitful.RetryPriorityProbabilistic(0.5)),
			limitful.WithRandom(func() float64 { return 0.5 })}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := limitfultest.NewManualClock(time.Unix(0, 0))
				c := newRate(t, 1)
				var order []string
				calls := 0
				retried := make(chan error, 1)
				go func() {
					retried <- limitful.RetryDo(t.Context(), func(ctx context.Context) error {
						return c.Do(ctx, func(context.Context) error {
							if calls++; calls == 1 {
								return errRetryOffline
							}
							order = append(order, "retry")
							return nil
						})
					}, append(test.options, limitful.WithClock(clock))...)
				}()
				synctest.Wait()
				blocker := hold(t.Context(), c)
				for i := range 3 {
					submitWith(t.Context(), c, limitful.JobOptions{Priority: 5}, func(context.Context) error {
						order = append(order, fmt.Sprint("new ", i))
						return nil
					})
					synctest.Wait()
				}
				clock.Advance(time.Second)
				synctest.Wait()
				blocker.finish(nil)
				wantNil(t, <-retried)
				c.Close(limitful.Drain)
				want := []string{"new 0", "new 1", "new 2", "retry"}
				if test.first {
					want = []string{"retry", "new 0", "new 1", "new 2"}
				}
				if !slices.Equal(order, want) {
					t.Errorf("got %v, want %v", order, want)
				}
			})
		})
	}
}

func TestAPanicInTheFunctionIsNotRetried(t *testing.T) {
	calls := 0
	value, err := limitful.Retry(t.Context(), func(context.Context) (int, error) {
		calls++
		panic("boom")
	}, limitful.WithShouldRetry(func(error) bool { return true }))
	task, ok := err.(*limitful.TaskError)
	if !ok || calls != 1 || value != 0 {
		t.Fatalf("calls %d, value %d, error %v", calls, value, err)
	}
	if panicked, ok := task.Err.(*limitful.PanicError); !ok || panicked.Value != "boom" || len(panicked.Stack) == 0 {
		t.Errorf("got %v", task.Err)
	}
}

func TestAPanicInThePolicyKeepsTheAttemptsErrors(t *testing.T) {
	for name, option := range map[string]limitful.RetryOption{
		"WithOnAttempt":   limitful.WithOnAttempt(func(limitful.Attempt) { panic("boom") }),
		"WithShouldRetry": limitful.WithShouldRetry(func(error) bool { panic("boom") }),
		"WithBackoff":     limitful.WithBackoff(func(limitful.Attempt) time.Duration { panic("boom") }),
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := limitful.RetryDo(t.Context(), failing(&calls, errRetryOffline), option)
			panicked, ok := errors.AsType[*limitful.PanicError](err)
			if calls != 1 || !ok || panicked.Value != "boom" {
				t.Fatalf("calls %d, error %v", calls, err)
			}
			if !errors.Is(err, limitful.ErrContractViolation) || !errors.Is(err, errRetryOffline) || !strings.Contains(err.Error(), name) {
				t.Errorf("got %v", err)
			}
		})
	}
}

func TestInvalidRetryNeverRuns(t *testing.T) {
	calls := 0
	for name, options := range map[string][]limitful.RetryOption{
		"WithAttempts":  {limitful.WithAttempts(0)},
		"WithDelay":     {limitful.WithDelay(-1)},
		"WithBackoff":   {limitful.WithDelay(time.Second), limitful.WithBackoff(limitful.ExponentialBackoff(1, 2))},
		"option 1":      {nil},
		"WithShouldRet": {limitful.WithShouldRetry(nil)},
	} {
		err := limitful.RetryDo(t.Context(), failing(&calls, nil), options...)
		if !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if calls != 0 {
		t.Errorf("ran %d times", calls)
	}
	if err := limitful.RetryDo(t.Context(), nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil function: %v", err)
	}
	if _, err := limitful.Retry[int](t.Context(), nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil function: %v", err)
	}
	var none context.Context
	if err := limitful.RetryDo(none, failing(&calls, nil)); !errors.Is(err, limitful.ErrInvalidConfig) || calls != 0 {
		t.Errorf("nil context: %v", err)
	}
}

func TestExponentialBackoff(t *testing.T) {
	const longest = time.Duration(math.MaxInt64)
	for _, test := range []struct {
		base, maximum time.Duration
		number        int
		want          time.Duration
	}{
		{100, 1000, 1, 100},
		{100, 1000, 2, 200},
		{100, 1000, 4, 800},
		{100, 1000, 5, 1000},
		{100, 1000, math.MaxInt, 1000},
		{100, 800, 4, 800},
		{3, 5, 2, 5},
		{1, longest, 63, 1 << 62},
		{1, longest, 64, longest},
		{longest, longest, 9, longest},
		{1000, 100, 1, 100},
		{1000, 0, 1, 1000},
		{1000, 0, 3, 4000},
		{1000, -1, math.MaxInt, longest},
		{0, 100, math.MaxInt, 0},
		{-5, 100, 3, 0},
	} {
		got := limitful.ExponentialBackoff(test.base, test.maximum)(limitful.Attempt{Number: test.number})
		if got != test.want {
			t.Errorf("base %d, maximum %d, attempt %d: got %d, want %d", test.base, test.maximum, test.number, got, test.want)
		}
	}
}
