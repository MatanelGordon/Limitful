# Test a gate without sleeping

Run application code against the public interface. The examples here are
behavioral tests; the [DX harness](_dx-harness/README.md)
only compiles examples against signatures. It cannot establish scheduling behavior.

## Cancel the middle job and prove the space is reusable

`testing/synctest` gives each test its own timeline. `Wait` lets runnable
goroutines finish until they are durably blocked. Hold the only slot on a
channel; cancel one queued caller and verify a replacement is admitted before
the running call is released. No race with an arbitrary wall-clock sleep.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
)

func TestRemoveMiddle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(3))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		entered, release := make(chan struct{}), make(chan struct{})
		done := make(chan error, 4)
		go func() {
			done <- c.Do(t.Context(), func(context.Context) error {
				close(entered)
				<-release
				return nil
			})
		}()
		<-entered
		submit := func() {
			done <- c.Do(t.Context(), func(context.Context) error { return nil })
		}
		go submit()
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		middle := make(chan error, 1)
		go func() {
			middle <- c.Do(ctx, func(context.Context) error {
				t.Error("cancelled job executed")
				return nil
			})
		}()
		synctest.Wait()
		go submit()
		synctest.Wait()
		cancel()
		if err := <-middle; !errors.Is(err, limitful.ErrCancelled) {
			t.Errorf("middle: %v", err)
		}
		go submit()
		synctest.Wait()
		if n := c.Snapshot().Queued; n != 3 {
			t.Errorf("replacement not queued: %d", n)
		}
		close(release)
		for range 4 {
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	})
}
```

## Cancel after launch

The caller hears `ErrCancelled` at once, the work's context is cancelled, and
the slot stays taken until the function returns. Hold the function on a channel
to see all three. Cancelling from inside the function removes any doubt about
who won the launch race.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
)

func TestCallerLeavesRunningReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		release := make(chan struct{})
		pages, err := limitful.Call(ctx, c, func(work context.Context) (int, error) {
			cancel()
			if work.Err() == nil {
				t.Error("the work's context is still alive")
			}
			<-release // a function that ignores its context
			return 42, nil
		})
		e, ok := errors.AsType[*limitful.Error](err)
		if pages != 0 || !ok || e.Stage != limitful.Executing || !errors.Is(err, context.Canceled) {
			t.Errorf("pages=%d err=%v", pages, err)
		}
		if n := c.Snapshot().InFlight; n != 1 {
			t.Errorf("slot released while the function runs: %d in flight", n)
		}
		close(release)
		synctest.Wait()
		if n := c.Snapshot().InFlight; n != 0 {
			t.Errorf("slot not released: %d in flight", n)
		}
	})
}
```

Test your own function for the same thing: after an error, assert on the
returned error, not on variables the function writes.

## Choose a time source

| You want | Use | Why |
| --- | --- | --- |
| Timers in the code under test to fire instantly, including your own `time.After` | `testing/synctest` with the default system clock | The bubble advances virtual time whenever every goroutine is durably blocked |
| To assert the state **at** an instant, or step a timer by an exact amount | [`limitfultest.ManualClock`](#step-time-with-manualclock) | Time moves only when you call `Advance` |
| A simulation or replay outside a `testing.T` | `limitfultest.ManualClock` driven by your loop | No test runtime is required |
| Your own simulation clock or epoch | A type implementing [`limitful.Clock`](#write-your-own-clock) | `Clock` is public API, not only a test seam (D-103) |

`limitfultest` lives in the core module at
`github.com/MatanelGordon/Limitful/go/limitfultest`, the way `httptest` sits
beside `net/http`. It has no dependencies and production code never imports it.
[GO-017](decisions.md#go-017-can-synctest-replace-clock) records why Go ships
both a public `Clock` and `ManualClock` even though `synctest` exists.

## Step time with ManualClock

`NewManualClock(start)` returns a `*ManualClock` with `Now`, `AfterFunc`,
`Advance(d)`, `Set(t)` and `Pending() int`. `Advance` steps to each due
instant in order and runs due callbacks synchronously, outside the clock's
lock, in registration order for ties. Inside a `synctest` bubble,
`synctest.Wait` then lets the goroutines those callbacks woke finish their
reaction. Here a queued job expires at exactly one second, not a moment earlier.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

func TestQueueWaitExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		release := make(chan struct{})
		running := make(chan error, 1)
		go func() {
			running <- c.Do(t.Context(), func(context.Context) error {
				<-release
				return nil
			})
		}()
		synctest.Wait()
		queued := make(chan error, 1)
		go func() {
			queued <- c.Do(t.Context(), func(context.Context) error {
				t.Error("expired job executed")
				return nil
			})
		}()
		synctest.Wait()
		clock.Advance(time.Second - time.Nanosecond)
		synctest.Wait()
		if len(queued) != 0 {
			t.Error("expired early")
		}
		clock.Advance(time.Nanosecond)
		err = <-queued
		e, ok := errors.AsType[*limitful.Error](err)
		if !ok || !errors.Is(err, limitful.ErrTimedOut) || e.Stage != limitful.QueueWait {
			t.Errorf("expected queue-wait timeout, got %v", err)
		}
		close(release)
		if err := <-running; err != nil {
			t.Fatal(err)
		}
	})
}
```

While a job is held, report with `t.Error`, not `t.Fatal`: leaving the test
there runs the deferred `Close`, which waits for that job, and `synctest`
reports a deadlock instead of your message.

The controller reads time and schedules wake-ups only through the clock you
pass, so your own `time.Sleep` calls do not move a `ManualClock`. Pass the
same clock to every timed owner that must agree, and keep backend
coordination time authoritative at the backend.

## Advance time outside a test bubble

A capacity simulation can replay a schedule without a `testing.T`. One
driver advances the clock; each throughput window opens exactly when the
clock reaches it.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

func simulate(ctx context.Context, read func(context.Context) error) error {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	c, err := limitful.NewThroughputController(1, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(1), limitful.WithClock(clock))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	if err := c.Do(ctx, read); err != nil {
		return err
	}
	clock.Advance(time.Minute + time.Nanosecond)
	return c.Do(ctx, read)
}
```

`read` must not wait for another Limitful timer here: the only driver is
blocked inside `Do` until it returns. Give a callback that waits on a timer
its own driver goroutine, or use a `synctest` bubble.

## Write your own Clock

`WithClock` accepts any `Clock` with `Now() time.Time` and
`AfterFunc(time.Duration, func()) func() bool`. Return a stop function that
reports whether it prevented the callback. Limitful may call all of these while
it holds a lock that the callback needs, so none of them may run the callback or
wait for a running one. Use a single monotonic timeline
for reads and wake-ups. The adapter below moves the epoch while preserving
timer durations; wrap a simulation scheduler the same way.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type shiftedClock struct {
	offset time.Duration
}

func (s shiftedClock) Now() time.Time {
	return time.Now().Add(s.offset)
}

func (s shiftedClock) AfterFunc(d time.Duration, fn func()) func() bool {
	return time.AfterFunc(d, fn).Stop
}

func replay(offset time.Duration) (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(1, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(10), limitful.WithClock(shiftedClock{offset: offset}))
}
```

## Where else to look

Keep live I/O outside bubbles. Use an in-memory dependency or the
[Redis outage dialer](redis-synchronization.md#testing). Exercise timeouts
with [rate](rate-controller.md#testing), elapsed schedules with
[retry](retry-decorator.md#testing), and partial results with
[batching](async-accumulator.md#testing). These are complementary to a race
detector, not a substitute for testing concurrent ownership.
