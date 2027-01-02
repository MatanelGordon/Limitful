package limitful_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// closing closes c on its own goroutine and returns a channel that is closed
// when Close returns.
func closing(c *limitful.RateController, mode limitful.ShutdownMode) <-chan struct{} {
	returned := make(chan struct{})
	go func() {
		c.Close(mode)
		close(returned)
	}()
	synctest.Wait()
	return returned
}

func isClosed(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// LC-001: a drain runs every queued job before Close returns.
// LC-004: new submissions are refused from the first moment.
// LC-005: Close returns only after the last function has.
func TestDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		running := hold(t.Context(), c)
		queued := submit(t.Context(), c, nothing)
		synctest.Wait()
		closed := closing(c, limitful.Drain)
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
		time.Sleep(24 * time.Hour) // without a period a drain has no limit
		if isClosed(closed) || isClosed(c.Done()) || running.work.Err() != nil {
			t.Error("the drain did not wait for running work")
		}
		running.finish(nil)
		wantNil(t, <-running.outcome)
		wantNil(t, <-queued)
		<-closed
		if !isClosed(c.Done()) {
			t.Error("Done is open after Close")
		}
	})
}

// LC-002: cancel-pending cancels queued jobs, and says shutdown was the cause.
// LC-003, LC-006 under D-248: without a graceful period running contexts end at
// once and their callers hear about it, but Close still waits for the function.
func TestCancelPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		running := hold(t.Context(), c)
		queued := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		closed := closing(c, limitful.CancelPending)
		for _, stopped := range []struct {
			outcome <-chan error
			stage   limitful.Stage
		}{{queued, limitful.Queued}, {running.outcome, limitful.Executing}} {
			err := <-stopped.outcome
			wantRefusal(t, err, limitful.ErrCancelled, stopped.stage)
			if !errors.Is(err, limitful.ErrClosed) {
				t.Errorf("%v does not name the shutdown", err)
			}
		}
		if context.Cause(running.work) != limitful.ErrClosed {
			t.Errorf("cause %v", context.Cause(running.work))
		}
		if isClosed(closed) || c.Snapshot().InFlight != 1 {
			t.Error("Close gave up on a running function")
		}
		running.finish(nil)
		<-closed
	})
}

// LC-003, LC-006 under D-248: with a graceful period, running work has until
// its end, counted from the first Close, in both modes.
func TestGracefulPeriod(t *testing.T) {
	for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
		t.Run(mode.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newRate(t, 1, limitful.WithGracefulShutdownPeriod(5*time.Second))
				running := hold(t.Context(), c)
				queued := submit(t.Context(), c, mustNotRun(t))
				synctest.Wait()
				start := time.Now()
				closed := closing(c, mode)
				time.Sleep(5*time.Second - time.Nanosecond)
				synctest.Wait()
				if running.work.Err() != nil || len(running.outcome) != 0 {
					t.Error("stopped early")
				}
				if left := len(queued) == 0; left != (mode == limitful.Drain) {
					t.Errorf("queued job still waiting: %v", left)
				}
				err := <-running.outcome
				wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
				if spent := time.Since(start); spent != 5*time.Second || !errors.Is(err, limitful.ErrClosed) {
					t.Errorf("%v after %v", err, spent)
				}
				wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
				if isClosed(closed) {
					t.Error("Close gave up on a running function")
				}
				running.finish(nil)
				<-closed
			})
		})
	}
}

// LC-003: work that finishes inside the graceful period succeeds.
func TestWorkFinishesInsideTheGracefulPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithGracefulShutdownPeriod(time.Minute))
		running := hold(t.Context(), c)
		start := time.Now()
		closed := closing(c, limitful.CancelPending)
		running.finish(nil)
		wantNil(t, <-running.outcome)
		<-closed
		if spent := time.Since(start); spent != 0 {
			t.Errorf("Close took %v", spent)
		}
	})
}

// LC-008, LC-010: cancel-pending during a drain cancels what is still queued,
// and every Close returns when the one shutdown is over.
func TestDrainEscalates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithGracefulShutdownPeriod(10*time.Second))
		running := hold(t.Context(), c)
		queued := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		start := time.Now()
		drained := closing(c, limitful.Drain)
		time.Sleep(4 * time.Second)
		if len(queued) != 0 {
			t.Error("the drain cancelled a queued job")
		}
		cancelled := closing(c, limitful.CancelPending)
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		if running.work.Err() != nil {
			t.Error("the escalation ended the graceful period")
		}
		<-running.work.Done()
		if spent := time.Since(start); spent != 10*time.Second {
			t.Errorf("the period was counted again: %v", spent)
		}
		running.finish(nil)
		<-drained
		<-cancelled
		c.Close(limitful.Drain)
	})
}

// LC-011: a drain after cancel-pending brings nothing back.
func TestDrainAfterCancelPendingChangesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		running := hold(t.Context(), c)
		queued := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		first := closing(c, limitful.CancelPending)
		second := closing(c, limitful.Drain)
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		running.finish(nil)
		<-first
		<-second
	})
}

// QA-019 (settled for Go): callers outside the queue were never admitted, so
// both modes refuse them with ErrClosed.
func TestCloseRefusesTheWaitingRoom(t *testing.T) {
	for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
		synctest.Test(t, func(t *testing.T) {
			c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.UnboundedWait))
			running := hold(t.Context(), c)
			submit(t.Context(), c, nothing)
			synctest.Wait()
			waiting := submit(t.Context(), c, mustNotRun(t))
			synctest.Wait()
			closed := closing(c, mode)
			err := <-waiting
			wantRefusal(t, err, limitful.ErrClosed, "")
			if errors.Is(err, limitful.ErrCancelled) {
				t.Errorf("%v: %v matches ErrCancelled", mode, err)
			}
			running.finish(nil)
			<-closed
		})
	}
}

// Closing a controller that was never used returns at once.
func TestCloseUnused(t *testing.T) {
	c := newRate(t, 1, limitful.WithGracefulShutdownPeriod(time.Hour))
	c.Close(limitful.Drain)
	<-c.Done()
}

// Close returns only when every outcome has been announced, also one that a
// timer or a leaving caller has caused on another goroutine.
func TestCloseWaitsForEveryAnnouncement(t *testing.T) {
	for _, stage := range []limitful.Stage{limitful.QueueWait, limitful.Queued} {
		t.Run(string(stage), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				release := make(chan struct{})
				c := newRate(t, 1, limitful.WithQueueWaitTimeout(time.Minute), limitful.WithObserver(func(e limitful.Event) {
					if e.Stage == stage {
						<-release
					}
				}))
				running := hold(t.Context(), c)
				ctx, cancel := context.WithCancel(t.Context())
				queued := submit(ctx, c, mustNotRun(t))
				synctest.Wait()
				if stage == limitful.Queued {
					cancel()
				} else {
					time.Sleep(time.Minute)
				}
				synctest.Wait()
				running.finish(nil)
				closed := closing(c, limitful.Drain)
				if isClosed(closed) || len(queued) != 0 {
					t.Error("Close or Do did not wait for the observer")
				}
				close(release)
				<-closed
				wantRefusal(t, <-queued, map[limitful.Stage]error{
					limitful.QueueWait: limitful.ErrTimedOut, limitful.Queued: limitful.ErrCancelled,
				}[stage], stage)
				cancel()
			})
		})
	}
}
