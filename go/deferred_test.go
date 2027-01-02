package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// receipts records what a terminal callback receives.
type receipts struct {
	mu     sync.Mutex
	events []limitful.Event
}

func (r *receipts) add(e limitful.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

func (r *receipts) all() []limitful.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.events)
}

func newDeferred(t *testing.T, options ...limitful.DeferredRetryOption) (*limitful.DeferredRetryQueue, *receipts) {
	t.Helper()
	r := &receipts{}
	q, err := limitful.NewDeferredRetryQueue(r.add, options...)
	if err != nil {
		t.Fatal(err)
	}
	return q, r
}

func submitDeferred(t *testing.T, q *limitful.DeferredRetryQueue, fn func(context.Context) error) {
	t.Helper()
	if err := q.Submit(t.Context(), fn); err != nil {
		t.Fatalf("not accepted: %v", err)
	}
}

func alwaysOffline(context.Context) error { return errRetryOffline }

// RD-015: Submit returns at once and the outcome arrives as an event.
func TestDeferredRetryReportsSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithDelay(time.Minute))
		sub := q.Subscribe(4)
		start, calls := time.Now(), 0
		submitDeferred(t, q, func(context.Context) error {
			if calls++; calls < 3 {
				return errRetryOffline
			}
			return nil
		})
		if len(got.all()) != 0 || time.Since(start) != 0 {
			t.Fatal("Submit waited for the outcome")
		}
		synctest.Wait()
		if s := q.Snapshot(); s != (limitful.RetrySnapshot{Attempts: 1, Delayed: 1}) {
			t.Errorf("snapshot %+v", s)
		}
		q.Close(limitful.Drain)
		events := got.all()
		if len(events) != 1 {
			t.Fatalf("got %d events", len(events))
		}
		e := events[0]
		if e.Kind != limitful.RetryFinished || e.Err != nil || e.Attempts != 3 || e.JobID == "" || e.ControllerID == "" ||
			!e.OccurredAt.Equal(start.Add(2*time.Minute)) {
			t.Errorf("got %+v", e)
		}
		if seen, open := <-sub.Events; !open || seen != e {
			t.Errorf("subscription got %+v", seen)
		}
		if _, open := <-sub.Events; open {
			t.Error("the subscription is open after Close")
		}
		if s := q.Snapshot(); s != (limitful.RetrySnapshot{Attempts: 3}) {
			t.Errorf("snapshot %+v", s)
		}
	})
}

// RD-016: exhaustion is reported with the error of every attempt.
func TestDeferredRetryReportsFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithAttempts(2))
		submitDeferred(t, q, alwaysOffline)
		q.Close(limitful.Drain)
		events := got.all()
		if len(events) != 1 || events[0].Attempts != 2 {
			t.Fatalf("got %+v", events)
		}
		exhausted, ok := errors.AsType[*limitful.RetryExhaustedError](events[0].Err)
		if !ok || len(exhausted.Unwrap()) != 2 || !errors.Is(exhausted, errRetryOffline) {
			t.Errorf("got %v", events[0].Err)
		}
	})
}

func TestDeferredRetryBoundsUnfinishedJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithMaxQueued(2), limitful.WithDelay(time.Hour), limitful.WithAttempts(2))
		release := make(chan struct{})
		submitDeferred(t, q, alwaysOffline)
		submitDeferred(t, q, func(context.Context) error { <-release; return nil })
		synctest.Wait() // one job is waiting, the other is running
		refused := func(context.Context) error { t.Error("a refused job ran"); return nil }
		if err := q.Submit(t.Context(), refused); !errors.Is(err, limitful.ErrQueueFull) {
			t.Errorf("got %v", err)
		}
		close(release)
		synctest.Wait()
		submitDeferred(t, q, func(context.Context) error { return nil })
		q.Close(limitful.Drain)
		if n := len(got.all()); n != 3 {
			t.Errorf("%d receipts for 3 accepted jobs", n)
		}
	})
}

// A callback at capacity can hand its job on, and Close still waits for it.
func TestATerminalCallbackCanSubmitAFollowUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var q *limitful.DeferredRetryQueue
		followed := false
		q, err := limitful.NewDeferredRetryQueue(func(e limitful.Event) {
			if e.Err == nil {
				<-time.After(time.Hour) // a slow callback
				followed = true
				return
			}
			if err := q.Submit(t.Context(), nothing); err != nil {
				t.Errorf("follow-up: %v", err)
			}
		}, limitful.WithMaxQueued(1), limitful.WithAttempts(1))
		if err != nil {
			t.Fatal(err)
		}
		submitDeferred(t, q, alwaysOffline)
		synctest.Wait()
		q.Close(limitful.Drain)
		if !followed {
			t.Error("Close did not wait for the callback")
		}
	})
}

func TestSubmitWithNamesTheJob(t *testing.T) {
	q, got := newDeferred(t, limitful.WithMaxQueued(1))
	release := make(chan struct{})
	job := limitful.JobOptions{ID: "order-17"}
	if err := q.SubmitWith(t.Context(), job, func(context.Context) error { <-release; return nil }); err != nil {
		t.Fatal(err)
	}
	full := refusalOf(t, q.SubmitWith(t.Context(), limitful.JobOptions{ID: "order-18"}, mustNotRun(t)))
	if full.Kind != limitful.ErrQueueFull || full.JobID != "order-18" {
		t.Errorf("got %v", full)
	}
	for name, job := range map[string]limitful.JobOptions{
		"Priority": {Priority: 1},
		"Cost":     {Cost: new(1)},
		"Deadline": {Deadline: time.Now().Add(time.Hour)},
	} {
		err := q.SubmitWith(t.Context(), job, mustNotRun(t))
		if !errors.Is(err, limitful.ErrInvalidJobOptions) || !strings.Contains(err.Error(), name) {
			t.Errorf("%s: %v", name, err)
		}
	}
	close(release)
	q.Close(limitful.Drain)
	if events := got.all(); len(events) != 1 || events[0].JobID != "order-17" {
		t.Errorf("got %+v", events)
	}
}

func TestSubmitContextBoundsAcceptanceOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type key struct{}
		q, got := newDeferred(t)
		ctx, cancel := context.WithCancel(context.WithValue(t.Context(), key{}, "trace-1"))
		calls := 0
		err := q.Submit(ctx, func(ctx context.Context) error {
			calls++
			if ctx.Err() != nil || ctx.Value(key{}) != "trace-1" {
				t.Errorf("attempt %d: error %v, value %v", calls, ctx.Err(), ctx.Value(key{}))
			}
			return errRetryOffline
		})
		if err != nil {
			t.Fatal(err)
		}
		cancel()
		err = q.Submit(ctx, func(context.Context) error { t.Error("ran"); return nil })
		if e, ok := errors.AsType[*limitful.Error](err); !ok || e.Kind != limitful.ErrCancelled || e.Stage != limitful.Queued ||
			!errors.Is(err, context.Canceled) {
			t.Errorf("a done context was accepted: %v", err)
		}
		q.Close(limitful.Drain)
		if calls != 3 || len(got.all()) != 1 {
			t.Errorf("calls %d, receipts %v", calls, got.all())
		}
	})
}

func TestCancelPendingEndsWaitingAndRunningJobs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithDelay(time.Hour))
		start := time.Now()
		for range 3 {
			submitDeferred(t, q, alwaysOffline)
		}
		submitDeferred(t, q, func(ctx context.Context) error { <-ctx.Done(); return context.Cause(ctx) })
		submitDeferred(t, q, func(ctx context.Context) error { <-ctx.Done(); return nil })
		synctest.Wait()
		q.Close(limitful.CancelPending)

		if time.Since(start) != 0 {
			t.Error("Close waited for a delay")
		}
		events := got.all()
		cancelled := 0
		for _, e := range events {
			if e.Err == nil {
				continue // the job that ignored the cancellation
			}
			cancelled++
			if !errors.Is(e.Err, limitful.ErrCancelled) || !errors.Is(e.Err, limitful.ErrClosed) || e.Attempts != 1 {
				t.Errorf("got %+v", e)
			}
		}
		if len(events) != 5 || cancelled != 4 {
			t.Errorf("%d receipts, %d cancelled", len(events), cancelled)
		}
		if s := q.Snapshot(); s.Delayed != 0 {
			t.Errorf("snapshot %+v", s)
		}
		q.Close(limitful.Drain) // harmless
	})
}

// LC-010: cancel-pending during a drain escalates it.
// LC-011: a later drain changes nothing.
func TestCancelPendingEscalatesADrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithDelay(time.Hour))
		start := time.Now()
		submitDeferred(t, q, alwaysOffline)
		go q.Close(limitful.Drain)
		synctest.Wait()
		err := q.Submit(t.Context(), alwaysOffline)
		if !errors.Is(err, limitful.ErrClosed) || errors.Is(err, limitful.ErrCancelled) {
			t.Errorf("submitted during a drain: %v", err)
		}
		select {
		case <-q.Done():
			t.Fatal("done while a job waits")
		default:
		}
		q.Close(limitful.CancelPending)
		<-q.Done()
		if events := got.all(); len(events) != 1 || !errors.Is(events[0].Err, limitful.ErrCancelled) || time.Since(start) != 0 {
			t.Errorf("got %+v after %v", events, time.Since(start))
		}
	})
}

// A job that fails after cancel-pending must not wait for another attempt.
func TestNoRetryAfterCancelPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, got := newDeferred(t, limitful.WithDelay(time.Hour))
		release := make(chan struct{})
		submitDeferred(t, q, func(context.Context) error { <-release; return errRetryOffline })
		synctest.Wait()
		go q.Close(limitful.CancelPending)
		synctest.Wait()
		close(release)
		<-q.Done()
		events := got.all()
		if len(events) != 1 || !errors.Is(events[0].Err, limitful.ErrCancelled) || !errors.Is(events[0].Err, errRetryOffline) {
			t.Errorf("got %+v", events)
		}
	})
}

// The predicate runs between the attempt and its delay, so a shutdown there
// finds the job neither running nor waiting.
func TestCancelPendingWhileDecidingToRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		deciding, decide := make(chan struct{}), make(chan struct{})
		q, got := newDeferred(t, limitful.WithShouldRetry(func(error) bool {
			close(deciding)
			<-decide
			return true
		}))
		submitDeferred(t, q, alwaysOffline)
		<-deciding
		go q.Close(limitful.CancelPending)
		synctest.Wait()
		close(decide)
		<-q.Done()
		if events := got.all(); len(events) != 1 || !errors.Is(events[0].Err, limitful.ErrCancelled) || events[0].Attempts != 1 {
			t.Errorf("got %+v", events)
		}
	})
}

func TestOneTimerServesTheEarliestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Unix(0, 0)
		clock := limitfultest.NewManualClock(start)
		var mu sync.Mutex
		var ran []string
		delays := map[string]time.Duration{"late": 3 * time.Second, "early": time.Second, "middle": 2 * time.Second}
		q, got := newDeferred(t, limitful.WithClock(clock), limitful.WithAttempts(2),
			limitful.WithBackoff(func(a limitful.Attempt) time.Duration { return delays[a.Err.Error()] }))
		for _, name := range []string{"late", "early", "middle"} {
			submitDeferred(t, q, func(context.Context) error {
				mu.Lock()
				defer mu.Unlock()
				if !clock.Now().Equal(start) {
					ran = append(ran, fmt.Sprint(name, " ", clock.Now().Sub(start)))
				}
				return errors.New(name)
			})
			synctest.Wait()
			if n := clock.Pending(); n != 1 {
				t.Errorf("%d timers", n)
			}
		}
		for range 3 {
			clock.Advance(time.Second)
			synctest.Wait()
		}
		if want := []string{"early 1s", "middle 2s", "late 3s"}; !slices.Equal(ran, want) {
			t.Errorf("ran %v, want %v", ran, want)
		}
		if clock.Pending() != 0 || len(got.all()) != 3 {
			t.Errorf("%d timers, %d receipts", clock.Pending(), len(got.all()))
		}
		q.Close(limitful.Drain)
	})
}

func TestADeferredRetryWithoutDelayNeedsNoTimer(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	q, got := newDeferred(t, limitful.WithDelay(0), limitful.WithClock(clock))
	submitDeferred(t, q, alwaysOffline)
	q.Close(limitful.Drain)
	if events := got.all(); len(events) != 1 || events[0].Attempts != 3 {
		t.Errorf("got %+v", events)
	}
}

func TestDeferredRetrySettlesAJobThatNeverReturns(t *testing.T) {
	for name, fn := range map[string]func(context.Context) error{
		"panic":  func(context.Context) error { panic("boom") },
		"goexit": func(context.Context) error { runtime.Goexit(); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			q, got := newDeferred(t, limitful.WithDelay(0))
			submitDeferred(t, q, fn)
			q.Close(limitful.Drain)
			events := got.all()
			if len(events) != 1 || events[0].Attempts != 1 {
				t.Fatalf("got %+v", events)
			}
			if _, ok := events[0].Err.(*limitful.TaskError); !ok {
				t.Errorf("got %v", events[0].Err)
			}
		})
	}
}

func TestAPanickingTerminalCallbackIsReported(t *testing.T) {
	q, err := limitful.NewDeferredRetryQueue(func(limitful.Event) { panic("boom") })
	if err != nil {
		t.Fatal(err)
	}
	sub := q.Subscribe(4)
	submitDeferred(t, q, func(context.Context) error { return nil })
	q.Close(limitful.Drain)
	if n := len(sub.Events); n != 2 {
		t.Fatalf("%d events, want 2", n)
	}
	failed, finished := <-sub.Events, <-sub.Events
	if _, ok := failed.Err.(*limitful.PanicError); !ok || failed.Kind != limitful.Failed || failed.JobID != finished.JobID {
		t.Errorf("got %+v", failed)
	}
	if finished.Kind != limitful.RetryFinished || finished.Err != nil {
		t.Errorf("got %+v", finished)
	}
}

func TestATerminalCallbackThatEndsItsGoroutineDoesNotBlockClose(t *testing.T) {
	q, err := limitful.NewDeferredRetryQueue(func(limitful.Event) { runtime.Goexit() })
	if err != nil {
		t.Fatal(err)
	}
	submitDeferred(t, q, func(context.Context) error { return nil })
	q.Close(limitful.Drain)
}

func TestInvalidDeferredRetryQueue(t *testing.T) {
	terminal := func(limitful.Event) {}
	for _, test := range []struct {
		terminal func(limitful.Event)
		options  []limitful.DeferredRetryOption
	}{
		{nil, nil},
		{terminal, []limitful.DeferredRetryOption{limitful.WithMaxQueued(0)}},
		{terminal, []limitful.DeferredRetryOption{limitful.WithDelay(1), limitful.WithBackoff(limitful.ExponentialBackoff(1, 2))}},
	} {
		if q, err := limitful.NewDeferredRetryQueue(test.terminal, test.options...); q != nil || !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("got %v, %v", q, err)
		}
	}
	q, _ := newDeferred(t)
	if err := q.Submit(t.Context(), nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil function: %v", err)
	}
	var none context.Context
	if err := q.Submit(none, nothing); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("nil context: %v", err)
	}
	q.Close(limitful.Drain) // an unused queue closes at once
}

func TestDeferredRetryUnderLoad(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const submitters, each = 8, 100
		q, got := newDeferred(t, limitful.WithMaxQueued(submitters*each), limitful.WithDelay(time.Microsecond))
		var group sync.WaitGroup
		for range submitters {
			group.Go(func() {
				for i := range each {
					calls := 0
					if err := q.Submit(t.Context(), func(context.Context) error {
						if calls++; calls <= i%4 {
							return errRetryOffline
						}
						return nil
					}); err != nil {
						t.Error(err)
					}
					q.Snapshot()
				}
			})
		}
		group.Wait()
		q.Close(limitful.Drain)
		failed, seen := 0, map[string]bool{}
		for _, e := range got.all() {
			seen[e.JobID] = true
			if e.Err != nil {
				failed++
			}
		}
		if len(seen) != submitters*each || len(got.all()) != submitters*each || failed != submitters*each/4 {
			t.Errorf("%d receipts for %d jobs, %d failed", len(got.all()), len(seen), failed)
		}
	})
}
