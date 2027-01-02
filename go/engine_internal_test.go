package limitful

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// timetable is a gate that lets one job start every interval, whatever runs.
type timetable struct {
	every time.Duration
	next  time.Time
}

func (*timetable) price(requested *int) (int, error) {
	if requested != nil {
		return *requested, nil
	}
	return 1, nil
}

func (g *timetable) check(now time.Time, _ int) eligibility {
	if now.Before(g.next) {
		return eligibility{at: g.next}
	}
	return eligibility{ready: true}
}

func (g *timetable) take(now time.Time, cost int) {
	g.next = now.Add(time.Duration(cost) * g.every)
}

func (*timetable) release(time.Time, int) {}

// countingClock counts the timers that are armed now.
type countingClock struct {
	systemClock
	armed *atomic.Int64
}

func (c countingClock) AfterFunc(d time.Duration, fn func()) func() bool {
	c.armed.Add(1)
	stop := c.systemClock.AfterFunc(d, func() { c.armed.Add(-1); fn() })
	return func() bool {
		stopped := stop()
		if stopped {
			c.armed.Add(-1)
		}
		return stopped
	}
}

func engineFor(t testing.TB, g gate, options ...RateOption) *engine {
	t.Helper()
	c, err := rate(options...)
	if err != nil {
		t.Fatal(err)
	}
	return newEngine(newDomain(c), g, c, newEventHub("test", c.clock, c.observer), "")
}

// A gate that knows when the next job becomes eligible gets one wake-up for
// the whole queue, and a start never comes early.
func TestOneWakeUpServesTheWholeQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var armed atomic.Int64
		e := engineFor(t, &timetable{every: time.Second}, WithClock(countingClock{armed: &armed}))
		start := time.Now()
		var starts []time.Duration
		work := func(context.Context) error {
			starts = append(starts, time.Since(start))
			return nil
		}
		ctx, cancel := context.WithCancel(t.Context())
		e.submit(t.Context(), submission{fn: work})
		front := e.submit(ctx, submission{fn: work, options: JobOptions{Priority: 1, Cost: new(5)}})
		for range 3 {
			e.submit(t.Context(), submission{fn: work})
		}
		synctest.Wait()
		if n := armed.Load(); n != 1 {
			t.Errorf("%d timers armed", n)
		}
		time.Sleep(time.Second / 2)
		cancel()
		e.cancel(front, ctx.Err())
		synctest.Wait()
		if n := armed.Load(); n != 1 {
			t.Errorf("%d timers armed after the front left", n)
		}
		e.shut(Drain)
		e.wait()
		want := []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}
		if !slices.Equal(starts, want) {
			t.Errorf("started at %v, want %v", starts, want)
		}
		if n := armed.Load(); n != 0 {
			t.Errorf("%d timers left", n)
		}
	})
}

// prepaid is a timetable that says what it knows about its credits.
type prepaid struct {
	timetable
	balance int
}

func (g *prepaid) take(now time.Time, cost int) {
	g.timetable.take(now, cost)
	g.balance -= cost
}

func (g *prepaid) earliest(time.Time, int) time.Time { return g.next }
func (g *prepaid) left(time.Time) int                { return g.balance }

// Each start announces what it spent, and a job that the rate holds back is
// announced once, however often it is looked at.
func TestCreditEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var seen []Event
		e := engineFor(t, &prepaid{timetable: timetable{every: time.Second}, balance: 10}, WithObserver(func(e Event) {
			mu.Lock()
			defer mu.Unlock()
			seen = append(seen, e)
		}))
		work := func(context.Context) error { return nil }
		for i, cost := range []int{2, 3, 1} {
			e.submit(t.Context(), submission{task: "t", fn: work, options: JobOptions{ID: strconv.Itoa(i), Cost: &cost}})
			synctest.Wait()
		}
		e.shut(Drain)
		e.wait()
		var got []string
		for _, e := range seen {
			if e.TaskName != "t" {
				t.Errorf("no task name in %+v", e)
			}
			got = append(got, fmt.Sprint(e.JobID, " ", e.Kind, " ", e.Duration, " ", e.Size, " ", e.Current))
		}
		want := []string{
			"0 credits-spent 0s 2 8", "0 item-complete 0s 0 0",
			"1 eligibility-delayed 2s 0 0", "1 credits-spent 0s 3 5", "1 item-complete 0s 0 0",
			"2 eligibility-delayed 3s 0 0", "2 credits-spent 0s 1 4", "2 item-complete 0s 0 0",
		}
		slices.Sort(got) // what one start causes for two jobs has no order
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("got %q", got)
		}
	})
}

// A deadline before the earliest possible start is refused at submission, and
// one at that very time is met.
func TestDeadlineBeforeTheEarliestStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := engineFor(t, &prepaid{timetable: timetable{every: time.Second}})
		ran := 0
		work := func(context.Context) error { ran++; return nil }
		e.submit(t.Context(), submission{fn: work})
		eligible := time.Now().Add(time.Second)
		early := e.submit(t.Context(), submission{fn: work, options: JobOptions{Deadline: eligible.Add(-1)}})
		exact := e.submit(t.Context(), submission{fn: work, options: JobOptions{Deadline: eligible}})
		<-early.done
		if refusal, ok := errors.AsType[*Error](early.err); !ok || refusal.Kind != ErrDeadlineUnreachable {
			t.Errorf("got %v", early.err)
		}
		e.shut(Drain)
		e.wait()
		if exact.err != nil || ran != 2 {
			t.Errorf("%d ran, outcome %v", ran, exact.err)
		}
	})
}

// A wake-up is dropped with the queue it was for.
func TestWakeUpEndsWithTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var armed atomic.Int64
		e := engineFor(t, &timetable{every: time.Hour}, WithClock(countingClock{armed: &armed}))
		e.submit(t.Context(), submission{fn: func(context.Context) error { return nil }})
		e.submit(t.Context(), submission{fn: func(context.Context) error { return nil }})
		e.shut(CancelPending)
		e.wait()
		if n := armed.Load(); n != 0 {
			t.Errorf("%d timers left", n)
		}
	})
}

// JO-020: the time limits are checked again at the start, so a job whose timer is
// late is still not started.
func TestLateTimerDoesNotStartAnExpiredJob(t *testing.T) {
	now := time.Unix(0, 0)
	for _, test := range []struct {
		name    string
		options []RateOption
		job     JobOptions
	}{
		{"queue-wait timeout", []RateOption{WithQueueWaitTimeout(time.Second)}, JobOptions{}},
		{"deadline", nil, JobOptions{Deadline: now.Add(time.Second)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			clock := &stoppedClock{now: now}
			e := engineFor(t, &slots{limit: 1}, append(test.options, WithClock(clock))...)
			release := make(chan struct{})
			running := holdJob(t, e, release)
			queued := e.submit(t.Context(), submission{options: test.job, fn: func(context.Context) error {
				t.Error("an expired job ran")
				return nil
			}})
			e.Lock()
			clock.now = now.Add(time.Second + 1)
			e.Unlock()
			close(release)
			<-running.done
			<-queued.done
			refusal, ok := errors.AsType[*Error](queued.err)
			if !ok || refusal.Kind != ErrTimedOut || refusal.Stage != QueueWait {
				t.Errorf("got %v", queued.err)
			}
			e.shut(Drain)
			e.wait()
		})
	}
}

// stoppedClock never fires a timer.
type stoppedClock struct{ now time.Time }

func (c *stoppedClock) Now() time.Time { return c.now }

func (*stoppedClock) AfterFunc(time.Duration, func()) func() bool {
	return func() bool { return true }
}

// A launched job's function is called exactly once, even when its caller left
// or a shutdown stopped it before the function was entered. Whoever hears
// Executing may wait for the function.
func TestLaunchedFunctionIsAlwaysCalled(t *testing.T) {
	for _, test := range []struct {
		name  string
		stop  func(*engine, *job)
		cause error // that the function sees
	}{
		{"caller leaves", func(e *engine, j *job) {
			ctx, cancel := context.WithCancel(j.ctx)
			j.ctx = ctx
			cancel()
			e.cancel(j, ctx.Err())
		}, context.Canceled},
		{"cancel-pending", func(e *engine, _ *job) { e.shut(CancelPending) }, ErrClosed},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := engineFor(t, &slots{limit: 1})
			calls := 0
			var work context.Context
			j := &job{engine: e, ctx: t.Context(), cost: 1, done: make(chan struct{}), fn: func(ctx context.Context) error {
				calls++
				work = ctx
				return ctx.Err()
			}}
			// Applying the effects later is a goroutine that is slow to start.
			launch, _ := e.admit(j, nil)
			test.stop(e, j)
			select {
			case <-j.done:
			default:
				launch.apply()
				t.Fatal("the caller still waits for the function")
			}
			refusal, ok := errors.AsType[*Error](j.err)
			if !ok || refusal.Kind != ErrCancelled || refusal.Stage != Executing {
				t.Errorf("got %v", j.err)
			}
			if calls != 0 || e.running.len != 1 {
				t.Errorf("%d calls and %d in flight before the launch", calls, e.running.len)
			}
			launch.apply()
			e.shut(Drain)
			e.wait()
			if calls != 1 {
				t.Fatalf("%d calls", calls)
			}
			if cause := context.Cause(work); cause != test.cause {
				t.Errorf("the function saw cause %v, want %v", cause, test.cause)
			}
		})
	}
}

// A marked job goes ahead of everything queued, in order among its like, but
// not ahead of the oldest job's turn. The mark does not reach the function.
func TestMarkedJobGoesFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := engineFor(t, &slots{limit: 1})
		release := make(chan struct{})
		e.submit(t.Context(), submission{fn: func(context.Context) error { <-release; return nil }})
		var order []string
		queue := func(ctx context.Context, name string, priority int) {
			e.submit(ctx, submission{options: JobOptions{Priority: priority}, fn: func(work context.Context) error {
				if goesFirst(work) {
					t.Errorf("%s hands the mark on", name)
				}
				order = append(order, name)
				return nil
			}})
		}
		marked := context.WithValue(t.Context(), goesFirstKey{}, true)
		queue(t.Context(), "normal", 0)
		queue(t.Context(), "urgent", 5)
		for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
			queue(marked, name, -5)
		}
		close(release)
		e.shut(Drain)
		e.wait()
		want := []string{"a", "b", "c", "d", "e", "f", "g", "normal", "h", "urgent"}
		if !slices.Equal(order, want) {
			t.Errorf("got %v, want %v", order, want)
		}
	})
}

// Entering and leaving the queue costs the same however long it is.
func BenchmarkCancelQueued(b *testing.B) {
	for _, queued := range []int{10, 100_000} {
		b.Run(fmt.Sprintf("behind %d", queued), func(b *testing.B) {
			e := engineFor(b, &slots{}, WithMaxQueued(queued+1))
			fn := func(context.Context) error { return nil }
			for range queued {
				e.submit(context.Background(), submission{fn: fn})
			}
			b.ReportAllocs()
			for b.Loop() {
				e.cancel(e.submit(context.Background(), submission{fn: fn}), context.Canceled)
			}
			b.StopTimer()
			e.shut(CancelPending)
			e.wait()
		})
	}
}

// BenchmarkHandOff is what running a function on its own goroutine and waiting
// for it costs without a controller; compare BenchmarkDoUncontended.
func BenchmarkHandOff(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		done := make(chan struct{})
		go func() { close(done) }()
		<-done
	}
}
