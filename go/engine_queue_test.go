package limitful_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// QA-001: a job enters a queue that has room.
// QA-002, QA-003: without configuration a full queue refuses at once.
// QA-011: no queued job is evicted for a newcomer.
func TestFullQueueRejectsTheNewcomer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(2))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		first := submit(t.Context(), c, nothing)
		second := submit(t.Context(), c, nothing)
		synctest.Wait()
		if n := c.Snapshot().Queued; n != 2 {
			t.Fatalf("%d queued", n)
		}
		// Do is called on this goroutine: it must not wait for room.
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrQueueFull, "")
		running.finish(nil)
		wantNil(t, <-first)
		wantNil(t, <-second)
	})
}

// QA-022: the default bound is 1024 queued jobs.
func TestDefaultQueueBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.CancelPending)
		running := hold(t.Context(), c)
		defer running.finish(nil)
		for range 1024 {
			submit(t.Context(), c, nothing)
		}
		synctest.Wait()
		if n := c.Snapshot().Queued; n != 1024 {
			t.Errorf("%d queued", n)
		}
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrQueueFull, "")
	})
}

// QA-004, QA-006: callers in the waiting room are all admitted once there is
// room, in an order nobody may rely on.
// QA-005: with the queue and the room full, the newcomer is refused.
// QA-010: the queue never exceeds its bound.
func TestWaitingRoom(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c *limitful.RateController
		c = newRate(t, 1, limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(2),
			limitful.WithObserver(func(limitful.Event) {
				if n := c.Snapshot().Queued; n > 1 {
					t.Errorf("%d queued", n)
				}
			}))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		var outcomes []<-chan error
		for range 3 {
			outcomes = append(outcomes, submit(t.Context(), c, nothing))
		}
		synctest.Wait()
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 2 {
			t.Errorf("queued %d, waiting %d", s.Queued, s.Waiting)
		}
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrWaitingRoomFull, "")
		running.finish(nil)
		for _, outcome := range outcomes {
			wantNil(t, <-outcome)
		}
	})
}

// QA-020, its first half: an unbounded waiting room takes every caller. That it
// gives up the bound on memory is said in the documentation, not at run time.
func TestUnboundedWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.UnboundedWait))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		var outcomes []<-chan error
		for range 2000 {
			outcomes = append(outcomes, submit(t.Context(), c, nothing))
		}
		synctest.Wait()
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 1999 {
			t.Errorf("queued %d, waiting %d", s.Queued, s.Waiting)
		}
		running.finish(nil)
		for _, outcome := range outcomes {
			wantNil(t, <-outcome)
		}
	})
}

// QA-007: a caller that leaves the waiting room never enters the queue.
// QA-009: a cancelled queued job is removed at once and never runs, and its
// place goes to a waiting caller.
func TestCancelledBeforeStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(2))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		queuedContext, cancelQueued := context.WithCancel(t.Context())
		queued := submit(queuedContext, c, mustNotRun(t))
		synctest.Wait()
		waitingContext, cancelWaiting := context.WithCancel(t.Context())
		waiting := submit(waitingContext, c, mustNotRun(t))
		synctest.Wait()
		survivor := submit(t.Context(), c, nothing)
		synctest.Wait()

		cancelWaiting()
		err := <-waiting
		wantRefusal(t, err, limitful.ErrCancelled, limitful.PreAdmission)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("no cause in %v", err)
		}
		cancelQueued()
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 0 {
			t.Errorf("queued %d, waiting %d", s.Queued, s.Waiting)
		}
		running.finish(nil)
		wantNil(t, <-survivor)
	})
}

// A context that has already ended never takes a slot, even a free one.
func TestEndedContextIsNotAdmitted(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	reason := errors.New("browser closed")
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(reason)
	err := c.Do(ctx, mustNotRun(t))
	wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, reason) ||
		!strings.Contains(err.Error(), "context canceled: browser closed") {
		t.Errorf("%v lost the context error or its cause", err)
	}
}

// QA-008: a job expires after exactly its queue-wait timeout and never runs.
// QA-013: a caller expires after exactly its pre-admission timeout.
// QA-015: the timeouts run one after another, each in its own stage.
func TestTimeoutStagesAreIndependent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(2),
			limitful.WithPreAdmissionTimeout(3*time.Second),
			limitful.WithQueueWaitTimeout(2*time.Second),
			limitful.WithExecutionTimeout(7*time.Second))
		defer c.Close(limitful.Drain)
		start := time.Now()
		at := func(want time.Duration) {
			t.Helper()
			if got := time.Since(start); got != want {
				t.Errorf("at %v, want %v", got, want)
			}
		}
		running := submit(t.Context(), c, func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		synctest.Wait()
		queued := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		// It waits 2 s outside, then has 2 s of its own in the queue.
		promoted := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		// It waits for a place that opens only after its 3 s.
		outside := submit(t.Context(), c, mustNotRun(t))

		wantRefusal(t, <-queued, limitful.ErrTimedOut, limitful.QueueWait)
		at(2 * time.Second)
		wantRefusal(t, <-outside, limitful.ErrTimedOut, limitful.PreAdmission)
		at(3 * time.Second)
		wantRefusal(t, <-promoted, limitful.ErrTimedOut, limitful.QueueWait)
		at(4 * time.Second)
		wantRefusal(t, <-running, limitful.ErrTimedOut, limitful.Execution)
		at(7 * time.Second)
	})
}

// QA-014: an execution timeout ends the work context, and the slot stays taken
// until the function returns.
func TestExecutionTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithExecutionTimeout(time.Second))
		defer c.Close(limitful.Drain)
		slow := hold(t.Context(), c)
		time.Sleep(time.Second - time.Nanosecond)
		synctest.Wait()
		if slow.work.Err() != nil {
			t.Fatal("timed out early")
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		if context.Cause(slow.work) != limitful.ErrTimedOut {
			t.Errorf("cause %v", context.Cause(slow.work))
		}
		next := submit(t.Context(), c, nothing)
		synctest.Wait()
		if len(slow.outcome) != 0 || c.Snapshot().InFlight != 1 || c.Snapshot().Queued != 1 {
			t.Error("the timeout gave the slot away")
		}
		broken := errors.New("connection reset")
		slow.finish(broken)
		err := <-slow.outcome
		wantRefusal(t, err, limitful.ErrTimedOut, limitful.Execution)
		if cause := refusalOf(t, err).Cause; cause != broken {
			t.Errorf("cause %v", cause)
		}
		wantNil(t, <-next)

		// A function that still succeeds after the signal has succeeded.
		late := hold(t.Context(), c)
		<-late.work.Done()
		late.finish(nil)
		wantNil(t, <-late.outcome)
	})
}

// QA-023: without an execution timeout, work is never timed out.
func TestNoExecutionTimeoutByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		err := c.Do(t.Context(), func(work context.Context) error {
			time.Sleep(1000 * time.Hour)
			return work.Err()
		})
		wantNil(t, err)
	})
}

// QA-021: a caller that cancels running work hears ErrCancelled at once, its
// work context ends at once, and the slot stays taken until the function returns.
// QA-024: the caller's deadline does the same, with the deadline as the cause.
func TestCallerLeavesRunningWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)

		ctx, cancel := context.WithCancel(t.Context())
		stubborn := hold(ctx, c)
		cancel()
		synctest.Wait()
		if len(stubborn.outcome) == 0 {
			stubborn.finish(nil)
			t.Fatal("Do still waits for the function")
		}
		wantRefusal(t, <-stubborn.outcome, limitful.ErrCancelled, limitful.Executing)
		if stubborn.work.Err() == nil {
			t.Error("the work context is alive")
		}
		next := submit(t.Context(), c, nothing)
		synctest.Wait()
		if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 1 {
			t.Errorf("in flight %d, queued %d", s.InFlight, s.Queued)
		}
		stubborn.finish(nil)
		wantNil(t, <-next)

		start := time.Now()
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		late := hold(ctx, c)
		if deadline, ok := late.work.Deadline(); !ok || !deadline.Equal(start.Add(time.Second)) {
			t.Errorf("deadline %v %v", deadline, ok)
		}
		err := <-late.outcome
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != time.Second {
			t.Errorf("%v after %v", err, time.Since(start))
		}
		late.finish(nil)
	})
}

// A job that would fit now still waits behind an older one that does not.
func TestNewcomerDoesNotOvertakeABlockedJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 5, time.Second, limitful.FixedWindow())
		var mu sync.Mutex // large and small start at the same instant
		var order []string
		spend := func(name string, cost int) <-chan error {
			done := submitWith(t.Context(), c, limitful.JobOptions{Cost: &cost}, func(context.Context) error {
				mu.Lock()
				defer mu.Unlock()
				order = append(order, name)
				return nil
			})
			synctest.Wait()
			return done
		}
		spend("first", 3)
		large := spend("large", 4)
		small := spend("small", 1) // two credits are left, but large comes first
		if !slices.Equal(order, []string{"first"}) || c.Snapshot().Queued != 2 {
			t.Errorf("started %v with %d queued", order, c.Snapshot().Queued)
		}
		wantNil(t, <-large)
		wantNil(t, <-small)
		c.Close(limitful.Drain)
	})
}

// QA-021: the cancellation wins even when the function returns first.
func TestCancellationBeatsTheResult(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	for _, result := range []error{nil, errors.New("declined"), context.Canceled} {
		ctx, cancel := context.WithCancel(t.Context())
		err := c.Do(ctx, func(context.Context) error { cancel(); return result })
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
	}
}

// QA-012, QA-017, JO-021: when a queue-wait timeout, a cancellation and a free
// slot fall on the same instant, each job still ends exactly once, and a job
// that was reported as not started did not run.
func TestSimultaneousEndsResolveOnce(t *testing.T) {
	for range 50 {
		synctest.Test(t, func(t *testing.T) {
			var events recorder
			c := newRate(t, 1, limitful.WithQueueWaitTimeout(time.Second), limitful.WithObserver(events.observe))
			ctx, cancel := context.WithCancel(t.Context())
			running := submit(t.Context(), c, func(context.Context) error {
				time.Sleep(time.Second)
				return nil
			})
			synctest.Wait()
			time.AfterFunc(time.Second, cancel)
			ran := false
			queued := submitWith(ctx, c, limitful.JobOptions{ID: "contested"}, func(context.Context) error {
				ran = true
				return nil
			})
			wantNil(t, <-running)
			err := <-queued
			c.Close(limitful.Drain)
			refusal, refused := err.(*limitful.Error)
			if refused && refusal.Stage != limitful.Executing && ran {
				t.Errorf("ran although %v", err)
			}
			if err == nil && !ran {
				t.Error("succeeded without running")
			}
			announced := 0
			for _, e := range events.of(limitful.ItemComplete) {
				if e.JobID == "contested" {
					announced++
				}
			}
			if announced != 1 {
				t.Errorf("announced %d times", announced)
			}
		})
	}
}

// QA-012, JO-021: a job whose context has ended is not started, even when the
// slot frees before its caller has noticed. The function that ends the context
// returns at once, so the queue moves while the callers are still asleep.
func TestEndedContextNeverStartsAQueuedJob(t *testing.T) {
	for name, options := range map[string]func(t *testing.T) []limitful.RateOption{
		"local": func(*testing.T) []limitful.RateOption { return nil },
		"on a scope": func(t *testing.T) []limitful.RateOption {
			provider, err := limitful.NewInMemorySynchronization()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(provider.Close)
			return []limitful.RateOption{limitful.WithSynchronization(provider.Scope("work"))}
		},
	} {
		t.Run(name, func(t *testing.T) {
			for range 100 {
				synctest.Test(t, func(t *testing.T) {
					c := newRate(t, 1, options(t)...)
					defer c.Close(limitful.Drain)
					ctx, cancel := context.WithCancel(t.Context())
					release := make(chan struct{})
					running := submit(t.Context(), c, func(context.Context) error {
						<-release
						cancel()
						return nil
					})
					synctest.Wait()
					var queued []<-chan error
					for range 5 {
						queued = append(queued, submit(ctx, c, mustNotRun(t)))
					}
					synctest.Wait()
					close(release)
					wantNil(t, <-running)
					for _, outcome := range queued {
						wantRefusal(t, <-outcome, limitful.ErrCancelled, limitful.Queued)
					}
				})
				if t.Failed() {
					return
				}
			}
		})
	}
}
