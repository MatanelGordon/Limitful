package limitful_test

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// leaveOnce returns an observer that ends its goroutine at the first event of
// this kind, as a failing t.FailNow does.
func leaveOnce(kind limitful.EventKind) func(limitful.Event) {
	var left atomic.Bool
	return func(e limitful.Event) {
		if e.Kind == kind && left.CompareAndSwap(false, true) {
			runtime.Goexit()
		}
	}
}

// An observer that leaves through runtime.Goexit takes only its own goroutine
// with it: every other caller gets its outcome and the shutdown completes.
func TestObserverThatLeavesStrandsNobody(t *testing.T) {
	t.Run("on the goroutine of the function", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			wantNil(t, <-submit(t.Context(), c, nothing))
			wantNil(t, c.Do(t.Context(), nothing))
			c.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of a timer", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithObserver(leaveOnce(limitful.ItemComplete)),
				limitful.WithQueueWaitTimeout(time.Second))
			running := hold(t.Context(), c)
			err := c.Do(t.Context(), mustNotRun(t))
			wantRefusal(t, err, limitful.ErrTimedOut, limitful.QueueWait)
			running.finish(nil)
			wantNil(t, <-running.outcome)
			c.Close(limitful.Drain)
		})
	})
	t.Run("on the goroutine of Close", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			running := hold(t.Context(), c)
			first := submit(t.Context(), c, mustNotRun(t))
			synctest.Wait()
			second := submitWith(t.Context(), c, limitful.JobOptions{ID: "second"}, mustNotRun(t))
			synctest.Wait()
			go c.Close(limitful.CancelPending) // settles all three together
			for _, outcome := range []<-chan error{first, second} {
				err := <-outcome
				wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
				if refusalOf(t, err).JobID == "" {
					t.Errorf("no job ID in %v", err)
				}
			}
			wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
			running.finish(nil)
			<-c.Done() // although Close never returned to its caller
		})
	})
	t.Run("on the goroutine of Do", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			ended, cancel := context.WithCancel(t.Context())
			cancel()
			returned := submit(ended, c, mustNotRun(t))
			synctest.Wait()
			if len(returned) != 0 {
				t.Errorf("Do returned %v on a goroutine that had ended", <-returned)
			}
			c.Close(limitful.Drain)
		})
	})
}

// A launched function is called even if the observer of the credits it spent
// leaves through runtime.Goexit.
func TestObserverOfCreditsCannotSkipTheFunction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(),
			limitful.WithObserver(leaveOnce(limitful.CreditsSpent)))
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		submit(t.Context(), c, func(context.Context) error { calls++; return nil })
		synctest.Wait()
		c.Close(limitful.Drain)
		if calls != 1 {
			t.Errorf("the function was called %d times", calls)
		}
	})
}
