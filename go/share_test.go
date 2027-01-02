package limitful_test

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// answer is what one call of a wrapped function returned.
type answer struct {
	value string
	err   error
}

// lookup is a wrapped function whose jobs the test holds and releases.
type lookup struct {
	call func(context.Context, string) (string, error)
	// entered delivers the work context of every job that starts.
	entered chan context.Context
	// release lets one job return, with this answer.
	release chan answer
	runs    atomic.Int64
}

// share wraps a lookup under c whose calls share a job by input.
func share(c limitful.Controller) *lookup {
	l := &lookup{entered: make(chan context.Context, 10), release: make(chan answer)}
	l.call = limitful.Wrap(c, func(work context.Context, _ string) (string, error) {
		l.runs.Add(1)
		l.entered <- work
		a := <-l.release
		return a.value, a.err
	}, limitful.WithShareJobBy(func(key string) string { return key }))
	return l
}

// start calls the function on a goroutine of its own and returns once that
// call waits for its job. It works inside a synctest bubble only.
func (l *lookup) start(ctx context.Context, key string) <-chan answer {
	done := make(chan answer, 1)
	go func() {
		value, err := l.call(ctx, key)
		done <- answer{value, err}
	}()
	synctest.Wait()
	return done
}

func wantAnswer(t testing.TB, got <-chan answer, want string) {
	t.Helper()
	if a := <-got; a.value != want || a.err != nil {
		t.Errorf("got %q, %v, want %q", a.value, a.err, want)
	}
}

// JO-031: calls with the key of a queued or a running job take no queue entry
// and no slot, and the function runs once.
// JO-036: each of them, and not the first call, is announced with the ID of
// the shared job.
func TestShareJoinsAQueuedOrRunningJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		l := share(limitful.Named(c, "settings"))
		blocker := hold(t.Context(), c)

		callers := []<-chan answer{l.start(t.Context(), "a"), l.start(t.Context(), "a")}
		if n := c.Snapshot().Queued; n != 1 {
			t.Errorf("%d queued for two calls", n)
		}
		blocker.finish(nil)
		<-l.entered
		callers = append(callers, l.start(t.Context(), "a"))
		if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 0 {
			t.Errorf("%d in flight, %d queued", s.InFlight, s.Queued)
		}
		l.release <- answer{value: "dark"}
		for _, caller := range callers {
			wantAnswer(t, caller, "dark")
		}
		if n := l.runs.Load(); n != 1 {
			t.Errorf("%d executions", n)
		}

		complete := events.of(limitful.ItemComplete)
		joined := events.of(limitful.CallCoalesced)
		if len(complete) != 2 || len(joined) != 2 {
			t.Fatalf("%d jobs complete, %d calls joined", len(complete), len(joined))
		}
		for _, e := range joined {
			if e.JobID == "" || e.JobID != complete[1].JobID || e.TaskName != "settings" || e.ControllerID == "" {
				t.Errorf("got %+v for job %q", e, complete[1].JobID)
			}
		}
	})
}

// JO-031: other keys, and other wrappers with the same key, run on their own.
func TestShareKeepsKeysAndWrappersApart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 5)
		defer c.Close(limitful.Drain)
		one, two := share(c), share(c)
		callers := []<-chan answer{one.start(t.Context(), "a"), one.start(t.Context(), "b"), two.start(t.Context(), "a")}
		if n := c.Snapshot().InFlight; n != 3 {
			t.Errorf("%d jobs, want 3", n)
		}
		one.release <- answer{value: "x"}
		one.release <- answer{value: "x"}
		two.release <- answer{value: "x"}
		for _, caller := range callers {
			wantAnswer(t, caller, "x")
		}
	})
}

// JO-032: a failure and a library outcome reach every caller too.
func TestShareDeliversEveryOutcomeToAll(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithQueueWaitTimeout(time.Second))
		defer c.Close(limitful.Drain)
		l := share(c)

		down := errors.New("down")
		first, second := l.start(t.Context(), "a"), l.start(t.Context(), "a")
		l.release <- answer{value: "partial", err: down}
		for _, caller := range []<-chan answer{first, second} {
			a := <-caller
			if task, ok := a.err.(*limitful.TaskError); !ok || task.Err != down || a.value != "" {
				t.Errorf("got %q, %v", a.value, a.err)
			}
		}

		blocker := hold(t.Context(), c)
		first, second = l.start(t.Context(), "a"), l.start(t.Context(), "a")
		for _, caller := range []<-chan answer{first, second} {
			wantRefusal(t, (<-caller).err, limitful.ErrTimedOut, limitful.QueueWait)
		}
		blocker.finish(nil)
		if n := l.runs.Load(); n != 1 {
			t.Errorf("%d executions, want the failed one only", n)
		}
	})
}

// JO-033: nothing is cached.
func TestShareStartsAnewAfterTheOutcome(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	runs := 0
	next := limitful.Wrap(c, func(context.Context, string) (int, error) { runs++; return runs, nil },
		limitful.WithShareJobBy(func(key string) string { return key }))
	for want := 1; want <= 3; want++ {
		if n, err := next(t.Context(), "a"); n != want || err != nil {
			t.Errorf("got %d, %v, want %d", n, err, want)
		}
	}
}

// JO-033: a job that is settled is not joined, even before its callers have
// heard. Otherwise an observer that calls again would wait for itself.
func TestShareFromAnObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var l *lookup
		var again answer
		var called atomic.Bool
		c := newRate(t, 1, limitful.WithQueueWaitTimeout(time.Second), limitful.WithObserver(func(e limitful.Event) {
			if errors.Is(e.Err, limitful.ErrTimedOut) && called.CompareAndSwap(false, true) {
				again.value, again.err = l.call(t.Context(), "a")
			}
		}))
		defer c.Close(limitful.Drain)
		l = share(c)
		blocker := hold(t.Context(), c)
		wantRefusal(t, (<-l.start(t.Context(), "a")).err, limitful.ErrTimedOut, limitful.QueueWait)
		wantRefusal(t, again.err, limitful.ErrTimedOut, limitful.QueueWait)
		blocker.finish(nil)
	})
}

// JO-034: a caller that leaves, the first one included, leaves alone and hears
// where the job is. The job goes on for the others.
func TestShareOneCallerLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.UnboundedWait))
		defer c.Close(limitful.Drain)
		l := share(c)
		running, queued := hold(t.Context(), c), make(chan struct{})
		second := submit(t.Context(), c, func(context.Context) error { <-queued; return nil })
		synctest.Wait()

		leave := func(stage limitful.Stage) {
			t.Helper()
			ctx, cancel := context.WithCancelCause(t.Context())
			caller := l.start(ctx, "a")
			left := errors.New("left")
			cancel(left)
			a := <-caller
			wantRefusal(t, a.err, limitful.ErrCancelled, stage)
			if a.value != "" || !errors.Is(a.err, left) || refusalOf(t, a.err).JobID == "" {
				t.Errorf("got %q, %v", a.value, a.err)
			}
		}
		first, cancelFirst := context.WithCancel(t.Context())
		starter := l.start(first, "a")
		stays := l.start(t.Context(), "a")
		leave(limitful.PreAdmission)
		running.finish(nil)
		synctest.Wait()
		leave(limitful.Queued)
		close(queued)
		wantNil(t, <-second)
		work := <-l.entered
		leave(limitful.Executing)
		cancelFirst()
		wantRefusal(t, (<-starter).err, limitful.ErrCancelled, limitful.Executing)
		synctest.Wait()
		if work.Err() != nil {
			t.Errorf("the job was cancelled while a caller waits: %v", work.Err())
		}
		l.release <- answer{value: "kept"}
		wantAnswer(t, stays, "kept")
	})
}

// JO-034: when the last caller leaves, a queued job is removed and never runs.
func TestShareLastCallerLeavesTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		l := share(c)
		blocker := hold(t.Context(), c)
		one, cancelOne := context.WithCancel(t.Context())
		two, cancelTwo := context.WithCancel(t.Context())
		defer cancelTwo()
		first, second := l.start(one, "a"), l.start(two, "a")
		cancelOne()
		wantRefusal(t, (<-first).err, limitful.ErrCancelled, limitful.Queued)
		if n := c.Snapshot().Queued; n != 1 {
			t.Errorf("%d queued while a caller waits", n)
		}
		cancelTwo()
		wantRefusal(t, (<-second).err, limitful.ErrCancelled, limitful.Queued)
		if n := c.Snapshot().Queued; n != 0 {
			t.Errorf("%d queued for nobody", n)
		}
		blocker.finish(nil)
		synctest.Wait()
		if l.runs.Load() != 0 {
			t.Error("a job that nobody waited for was run")
		}
	})
}

// JO-034: when the last caller leaves, running work is cancelled, that caller
// returns at once with its own reason, and the slot stays taken until the
// function returns. A call that comes now cannot join the cancelled job.
func TestShareLastCallerLeavesRunningWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		defer c.Close(limitful.Drain)
		l := share(c)
		// The cause that a job of another controller sees when that one shuts down.
		ctx, cancel := context.WithTimeoutCause(t.Context(), time.Second, limitful.ErrClosed)
		defer cancel()
		abandoned := l.start(ctx, "a")
		work := <-l.entered
		if _, limited := work.Deadline(); limited {
			t.Error("the shared job took over the deadline of one caller")
		}
		a := <-abandoned // one second later
		wantRefusal(t, a.err, limitful.ErrCancelled, limitful.Executing)
		if !errors.Is(a.err, context.DeadlineExceeded) || errors.Is(a.err, context.Canceled) {
			t.Errorf("got %v, want the caller's own deadline", a.err)
		}
		if work.Err() == nil || !errors.Is(context.Cause(work), limitful.ErrClosed) {
			t.Errorf("the work goes on for nobody: %v", context.Cause(work))
		}

		fresh := l.start(t.Context(), "a")
		<-l.entered
		if n := c.Snapshot().InFlight; n != 2 {
			t.Errorf("%d in flight, want the stubborn job and the new one", n)
		}
		l.release <- answer{value: "same"}
		l.release <- answer{value: "same"}
		wantAnswer(t, fresh, "same")
	})
}

// JO-034: under any timing, a caller that stays never hears that the job was
// cancelled, whoever leaves, and every key is free in the end.
func TestShareNeverCancelsACallerThatStays(t *testing.T) {
	c := newRate(t, 4)
	get := limitful.Wrap(c, func(work context.Context, n int) (string, error) {
		for range 3 {
			if work.Err() != nil {
				return "", work.Err()
			}
		}
		return strconv.Itoa(n), nil
	}, limitful.WithShareJobBy(strconv.Itoa))

	var callers sync.WaitGroup
	for g := range 16 {
		callers.Go(func() {
			for i := range 300 {
				key := i % 2
				ctx, cancel := context.WithCancel(t.Context())
				stays := (g+i)%3 == 0
				if !stays {
					go cancel()
				}
				value, err := get(ctx, key)
				if err == nil && value != strconv.Itoa(key) || stays && err != nil || err != nil && !errors.Is(err, limitful.ErrCancelled) {
					t.Errorf("stays %t: got %q, %v for %d", stays, value, err, key)
				}
				cancel()
			}
		})
	}
	callers.Wait()
	c.Close(limitful.Drain)
	if s := c.Snapshot(); s.InFlight != 0 || s.Queued != 0 {
		t.Errorf("%d in flight, %d queued", s.InFlight, s.Queued)
	}
}

// The shared job sees the values of the call that started it.
func TestShareUsesTheFirstCallersValues(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type trace struct{}
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		l := share(c)
		first := l.start(context.WithValue(t.Context(), trace{}, "first"), "a")
		second := l.start(context.WithValue(t.Context(), trace{}, "second"), "a")
		if got := (<-l.entered).Value(trace{}); got != "first" {
			t.Errorf("the job sees %v", got)
		}
		l.release <- answer{value: "x"}
		wantAnswer(t, first, "x")
		wantAnswer(t, second, "x")
	})
}

// A call whose context has already ended is refused like any other, and
// neither starts a job nor joins one.
func TestShareWithAnEndedContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		l := share(c)
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := l.call(ended, "a")
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
		stays := l.start(t.Context(), "a")
		_, err = l.call(ended, "a")
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
		var none context.Context
		if _, err = l.call(none, "a"); !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("nil context: %v", err)
		}
		l.release <- answer{value: "x"}
		wantAnswer(t, stays, "x")
		if n := len(events.of(limitful.CallCoalesced)); l.runs.Load() != 1 || n != 0 {
			t.Errorf("%d executions, %d joined", l.runs.Load(), n)
		}
	})
}

// A shutdown reaches every caller of a job, running or queued.
func TestShareShutdownCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		l := share(c)
		running := []<-chan answer{l.start(t.Context(), "a"), l.start(t.Context(), "a")}
		queued := []<-chan answer{l.start(t.Context(), "b"), l.start(t.Context(), "b")}
		go c.Close(limitful.CancelPending)
		for stage, callers := range map[limitful.Stage][]<-chan answer{limitful.Executing: running, limitful.Queued: queued} {
			for _, caller := range callers {
				err := (<-caller).err
				wantRefusal(t, err, limitful.ErrCancelled, stage)
				if !errors.Is(err, limitful.ErrClosed) {
					t.Errorf("got %v, want the shutdown as its cause", err)
				}
			}
		}
		// The function still runs, but the controller takes no new calls.
		_, err := l.call(t.Context(), "a")
		wantRefusal(t, err, limitful.ErrClosed, "")
		l.release <- answer{}
		<-c.Done()
	})
}

// A drain finishes a shared job for the calls that joined before it began.
// Later calls are refused, even one that could still join.
func TestShareShutdownDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		l := share(c)
		first, second := l.start(t.Context(), "a"), l.start(t.Context(), "a")
		go c.Close(limitful.Drain)
		synctest.Wait()
		for _, key := range []string{"a", "b"} {
			_, err := l.call(t.Context(), key)
			wantRefusal(t, err, limitful.ErrClosed, "")
		}
		l.release <- answer{value: "x"}
		wantAnswer(t, first, "x")
		wantAnswer(t, second, "x")
		<-c.Done()
	})
}

// WrapDo shares too, and a panic is a failure like any other.
func TestShareWrapDo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		release := make(chan struct{})
		refresh := limitful.WrapDo(c, func(context.Context, int) error { <-release; panic("boom") },
			limitful.WithShareJobBy(strconv.Itoa))
		outcomes := make(chan error, 3)
		for range 3 {
			go func() { outcomes <- refresh(t.Context(), 1) }()
		}
		synctest.Wait()
		if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 0 {
			t.Errorf("%d in flight, %d queued", s.InFlight, s.Queued)
		}
		close(release)
		for range 3 {
			err := <-outcomes
			if p, ok := errors.AsType[*limitful.PanicError](err); !ok || p.Value != "boom" {
				t.Errorf("got %v", err)
			}
		}
	})
}

// JO-035: sharing and deduplication exclude each other, in either order.
func TestShareExcludesDeduplication(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	fn := func(_ context.Context, n int) (int, error) { t.Error("run"); return n, nil }
	sharing, dedup := limitful.WithShareJobBy(strconv.Itoa), limitful.WithDeduplicateBy(strconv.Itoa)
	for _, options := range [][]limitful.WrapOption[int]{{sharing, dedup}, {dedup, sharing}} {
		call := limitful.Wrap(c, fn, options...)
		for range 2 {
			if n, err := call(t.Context(), 1); n != 0 || !errors.Is(err, limitful.ErrInvalidConfig) {
				t.Errorf("got %d, %v", n, err)
			}
		}
	}
}

// A missing or panicking key function, and a controller that cannot share,
// are errors on every call.
func TestShareInvalid(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	byNumber := limitful.WithShareJobBy(strconv.Itoa)
	gate := &foreign{}
	own := &guarded{RateController: c}
	for name, call := range map[string]func(context.Context, int) (int, error){
		"no key":     limitful.Wrap(c, double, limitful.WithShareJobBy[int](nil)),
		"foreign":    limitful.Wrap(gate, double, byNumber),
		"named view": limitful.Wrap(limitful.Named(gate, "x"), double, byNumber),
		"embedding":  limitful.Wrap(own, double, byNumber),
	} {
		for range 2 {
			if n, err := call(t.Context(), 3); n != 0 || !errors.Is(err, limitful.ErrInvalidConfig) {
				t.Errorf("%s: got %d, %v", name, n, err)
			}
		}
	}
	if gate.calls != 0 || own.calls != 0 {
		t.Error("a refused call ran anyway")
	}

	// The error names the controller at fault, not the view of it.
	view := limitful.Named(limitful.Named(gate, "x"), "y")
	for _, option := range []limitful.WrapOption[int]{byNumber, limitful.WithDeduplicateBy(strconv.Itoa)} {
		_, err := limitful.Wrap(view, double, option)(t.Context(), 3)
		if err == nil || !strings.Contains(err.Error(), "foreign") {
			t.Errorf("got %v", err)
		}
	}

	_, err := limitful.Wrap(c, double, limitful.WithShareJobBy(func(int) string { panic("key") }))(t.Context(), 3)
	wantRefusal(t, err, limitful.ErrContractViolation, "")
	if p, ok := errors.AsType[*limitful.PanicError](err); !ok || p.Value != "key" {
		t.Errorf("got %v", err)
	}
}

// JO-031: calls that come together share one job, also those that arrive before
// it has reached the controller. The function waits for all of them to join.
func TestShareBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callers, bursts = 6, 300
		joined := make(chan struct{}, callers)
		c := newRate(t, callers, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.CallCoalesced {
				joined <- struct{}{}
			}
		}))
		defer c.Close(limitful.Drain)
		get := limitful.WrapDo(c, func(context.Context, int) error {
			for range callers - 1 {
				<-joined
			}
			return nil
		}, limitful.WithShareJobBy(strconv.Itoa))
		for range bursts {
			begin := make(chan struct{})
			var burst sync.WaitGroup
			for range callers {
				burst.Go(func() {
					<-begin
					wantNil(t, get(t.Context(), 1))
				})
			}
			synctest.Wait()
			close(begin)
			burst.Wait()
		}
	})
}

// A job that ends leaves the one that followed it open for others to join.
func TestShareEndedJobKeepsItsSuccessor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var l *lookup
		var called atomic.Bool
		second := make(chan answer, 1)
		c := newRate(t, 4, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.ItemComplete && called.CompareAndSwap(false, true) {
				go func() {
					value, err := l.call(t.Context(), "a")
					second <- answer{value, err}
				}()
				synctest.Wait() // the successor runs before the first job is forgotten
			}
		}))
		defer c.Close(limitful.Drain)
		l = share(c)
		first := l.start(t.Context(), "a")
		<-l.entered
		l.release <- answer{value: "one"}
		wantAnswer(t, first, "one")
		<-l.entered
		third := l.start(t.Context(), "a")
		if n := l.runs.Load(); n != 2 {
			t.Fatalf("%d executions, want 2: the third call must join the second job", n)
		}
		l.release <- answer{value: "two"}
		wantAnswer(t, second, "two")
		wantAnswer(t, third, "two")
	})
}

// A caller whose context ends after the job was settled, but before it has
// heard, gets the outcome like everyone else.
func TestShareLeavingTooLate(t *testing.T) {
	for name, settle := range map[string]func(*limitful.RateController, *lookup){
		"finished":  func(_ *limitful.RateController, l *lookup) { l.release <- answer{value: "x"} },
		"abandoned": func(c *limitful.RateController, _ *lookup) { go c.Close(limitful.CancelPending) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				c := newRate(t, 1, limitful.WithObserver(func(e limitful.Event) {
					if e.Kind == limitful.ItemComplete {
						cancel()
						synctest.Wait() // both callers have noticed
					}
				}))
				l := share(c)
				callers := []<-chan answer{l.start(ctx, "a"), l.start(ctx, "a")}
				settle(c, l)
				for _, caller := range callers {
					a := <-caller
					if name == "finished" && (a.value != "x" || a.err != nil) {
						t.Errorf("got %q, %v", a.value, a.err)
					}
					if name == "abandoned" && !errors.Is(a.err, limitful.ErrClosed) {
						t.Errorf("got %v, want the shutdown as its cause", a.err)
					}
				}
				if name == "abandoned" {
					l.release <- answer{}
				}
				c.Close(limitful.Drain)
			})
		})
	}
}

// slowCause is a context that lets the test act while its cause is read.
type slowCause struct {
	context.Context
	before func()
}

func (c slowCause) Value(key any) any {
	if c.Err() != nil {
		c.before()
	}
	return c.Context.Value(key)
}

// A shutdown that gets to the job before its last caller has cancelled it is
// the reason that caller hears.
func TestShareShutdownBeatsTheLastCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		l := share(c)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var once atomic.Bool
		caller := l.start(slowCause{ctx, func() {
			if once.CompareAndSwap(false, true) {
				go c.Close(limitful.CancelPending)
				synctest.Wait()
			}
		}}, "a")
		<-l.entered
		cancel()
		err := (<-caller).err
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
		if !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("got %v, want the shutdown as its cause", err)
		}
		l.release <- answer{}
		<-c.Done()
	})
}
