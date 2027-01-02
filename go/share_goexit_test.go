package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// An observer that leaves through runtime.Goexit while the shared job is being
// submitted costs the callers nothing: they get the job's own outcome, and the
// job still follows them.
func TestShareObserverLeavesDuringTheSubmission(t *testing.T) {
	setup := func(t *testing.T, kind limitful.EventKind) (*limitful.ThroughputController, *lookup) {
		c, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(), limitful.WithObserver(leaveOnce(kind)))
		if err != nil {
			t.Fatal(err)
		}
		return c, share(c)
	}
	t.Run("the job runs", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, l := setup(t, limitful.CreditsSpent)
			defer c.Close(limitful.Drain)
			first, second := l.start(t.Context(), "a"), l.start(t.Context(), "a")
			if work := <-l.entered; work.Err() != nil {
				t.Errorf("the job was cancelled: %v", context.Cause(work))
			}
			l.release <- answer{value: "x"}
			wantAnswer(t, first, "x")
			wantAnswer(t, second, "x")
			if n := l.runs.Load(); n != 1 {
				t.Errorf("%d executions", n)
			}
		})
	})
	t.Run("the callers leave", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c, l := setup(t, limitful.EligibilityDelayed)
			defer c.Close(limitful.Drain)
			wantNil(t, c.Do(t.Context(), nothing))
			ctx, cancel := context.WithCancel(t.Context())
			queued := l.start(ctx, "a")
			if n := c.Snapshot().Queued; n != 1 || len(queued) != 0 {
				t.Errorf("%d queued, %d callers answered", n, len(queued))
			}
			cancel()
			wantRefusal(t, (<-queued).err, limitful.ErrCancelled, limitful.Queued)
			if n := c.Snapshot().Queued; n != 0 {
				t.Errorf("%d queued for nobody", n)
			}
		})
	})
	t.Run("the job is refused", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
			defer c.Close(limitful.Drain)
			running := hold(t.Context(), c)
			waiting := submit(t.Context(), c, nothing)
			synctest.Wait()
			wantRefusal(t, (<-share(c).start(t.Context(), "a")).err, limitful.ErrQueueFull, "")
			running.finish(nil)
			wantNil(t, <-waiting)
		})
	})
}

// The same when a grouping controller refuses the job before it reaches a
// queue: the callers hear that refusal.
func TestShareObserverLeavesDuringARefusalWithoutAGroup(t *testing.T) {
	for _, kind := range []limitful.EventKind{limitful.GroupCapacityReached, limitful.ItemComplete} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var left atomic.Bool
				c := newTenants(t, slotsFor(1), time.Minute, 1, limitful.WithObserver(func(e limitful.Event) {
					if e.Kind == kind && e.Group == "b" && left.CompareAndSwap(false, true) {
						runtime.Goexit()
					}
				}))
				wantNil(t, c.For("a").Do(t.Context(), nothing))
				l := share(c.For("b"))
				for range 2 { // the observer leaves during the first
					err := (<-l.start(t.Context(), "k")).err
					wantRefusal(t, err, limitful.ErrGroupCapacityReached, "")
					if refusalOf(t, err).JobID == "" {
						t.Errorf("no job ID in %v", err)
					}
				}
				if !left.Load() {
					t.Error("the observer heard nothing")
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

// An observer that leaves at every event changes no outcome of a shared job.
func TestShareObserverAlwaysLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithObserver(func(limitful.Event) { runtime.Goexit() }))
		l := share(c)
		ctx, cancel := context.WithCancel(t.Context())
		left := l.start(ctx, "a")
		<-l.entered
		cancel()
		wantRefusal(t, (<-left).err, limitful.ErrCancelled, limitful.Executing)
		stays := l.start(t.Context(), "a")
		l.release <- answer{}
		<-l.entered
		l.release <- answer{value: "x"}
		wantAnswer(t, stays, "x")
		go c.Close(limitful.Drain)
		<-c.Done()
	})
}

// A caller that an observer ends while it joins is no longer waiting: once the
// others have left, before or after that, the job is cancelled.
func TestShareObserverEndsAJoiningCaller(t *testing.T) {
	for name, leaveFirst := range map[string]bool{"before the others leave": false, "after the others have left": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var starter <-chan answer
				var left answer
				c := newRate(t, 1, limitful.WithObserver(func(e limitful.Event) {
					if e.Kind != limitful.CallCoalesced {
						return
					}
					if leaveFirst {
						cancel()
						left = <-starter
					}
					runtime.Goexit()
				}))
				defer c.Close(limitful.Drain)
				l := share(c)
				starter = l.start(ctx, "a")
				work := <-l.entered
				joining := l.start(t.Context(), "a")
				if !leaveFirst {
					wantNil(t, work.Err())
					cancel()
					left = <-starter
				}
				wantRefusal(t, left.err, limitful.ErrCancelled, limitful.Executing)
				synctest.Wait()
				if !errors.Is(work.Err(), context.Canceled) {
					t.Error("the work goes on for nobody")
				}
				if len(joining) != 0 {
					t.Error("a call returned on a goroutine that had ended")
				}
				l.release <- answer{}
			})
		})
	}
}

// The cancellation that the last caller causes may end that goroutine as well:
// here the observer leaves when the job is delayed and again when it is cancelled.
func TestShareObserverLeavesTwice(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewThroughputController(1, time.Hour, limitful.FixedWindow(), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.EligibilityDelayed || e.Err != nil {
				runtime.Goexit()
			}
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))
		ctx, cancel := context.WithCancel(t.Context())
		queued := share(c).start(ctx, "a")
		cancel()
		wantRefusal(t, (<-queued).err, limitful.ErrCancelled, limitful.Queued)
	})
}
