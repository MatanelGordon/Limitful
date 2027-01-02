package limitful

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// holdJob starts a job of e that runs until release is closed.
func holdJob(t *testing.T, e *engine, release <-chan struct{}) *job {
	t.Helper()
	entered := make(chan struct{})
	j := e.submit(t.Context(), submission{fn: func(context.Context) error { close(entered); <-release; return nil }})
	<-entered
	return j
}

// Neither a job that leaves the queue nor a function that returns leaves its
// timer armed.
func TestNoTimerOutlivesItsJob(t *testing.T) {
	var armed atomic.Int64
	e := engineFor(t, &slots{limit: 1}, WithClock(countingClock{armed: &armed}),
		WithQueueWaitTimeout(time.Hour), WithExecutionTimeout(time.Hour))
	release := make(chan struct{})
	running := holdJob(t, e, release)
	queued := e.submit(t.Context(), submission{fn: func(context.Context) error { return nil }})
	if n := armed.Load(); n != 2 {
		t.Fatalf("%d timers armed, want the execution and the queue-wait timer", n)
	}
	e.cancel(queued, context.Canceled)
	<-queued.done
	if n := armed.Load(); n != 1 {
		t.Errorf("%d timers armed after the queued job left", n)
	}
	close(release)
	<-running.done
	e.shut(Drain)
	e.wait()
	if n := armed.Load(); n != 0 {
		t.Errorf("%d timers left", n)
	}
}

// A caller that enters the queue drops its pre-admission timer. A shutdown arms
// one graceful-period timer, however often Close is called, and drops it at its
// end.
func TestNoTimerOutlivesThePromotionOrTheShutdown(t *testing.T) {
	var armed atomic.Int64
	e := engineFor(t, &slots{limit: 1}, WithClock(countingClock{armed: &armed}), WithMaxQueued(1),
		WithOverflow(Wait), WithMaxWaiting(1), WithPreAdmissionTimeout(time.Hour), WithGracefulShutdownPeriod(time.Hour))
	release := make(chan struct{})
	holdJob(t, e, release)
	nothing := func(context.Context) error { return nil }
	queued := e.submit(t.Context(), submission{fn: nothing})
	waiting := e.submit(t.Context(), submission{fn: nothing})
	if n := armed.Load(); n != 1 {
		t.Fatalf("%d timers armed, want the pre-admission timer", n)
	}
	e.cancel(queued, context.Canceled) // the waiting caller takes the place
	if n := armed.Load(); n != 0 || e.queue.len != 1 {
		t.Errorf("%d timers armed with %d queued", n, e.queue.len)
	}
	e.shut(Drain)
	e.shut(Drain)
	if n := armed.Load(); n != 1 {
		t.Errorf("%d timers armed by two calls of Close", n)
	}
	close(release)
	e.wait()
	<-waiting.done
	if n := armed.Load(); n != 0 {
		t.Errorf("%d timers left after the shutdown", n)
	}
}
