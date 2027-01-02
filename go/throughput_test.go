package limitful_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

const ms = time.Millisecond

// newThroughput returns a controller, failing the test when it is refused.
func newThroughput(t testing.TB, limit int, per time.Duration, strategy limitful.ThroughputStrategy, options ...limitful.ThroughputOption) *limitful.ThroughputController {
	t.Helper()
	c, err := limitful.NewThroughputController(limit, per, strategy, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// diary notes which job started when.
type diary struct {
	began time.Time
	mu    sync.Mutex
	names []string
	at    []time.Duration
}

func newDiary() *diary { return &diary{began: time.Now()} }

// note returns a job that writes its name down.
func (d *diary) note(name string) func(context.Context) error {
	return func(context.Context) error {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.names = append(d.names, name)
		d.at = append(d.at, time.Since(d.began))
		return nil
	}
}

// enqueue submits a job and returns when it has been taken in.
func (d *diary) enqueue(t testing.TB, c limitful.JobController, name string, job limitful.JobOptions) <-chan error {
	done := submitWith(t.Context(), c, job, d.note(name))
	synctest.Wait()
	return done
}

func (d *diary) wantNames(t testing.TB, want ...string) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if !slices.Equal(d.names, want) {
		t.Errorf("started %v, want %v", d.names, want)
	}
}

func (d *diary) wantTimes(t testing.TB, want ...time.Duration) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	if !slices.Equal(d.at, want) {
		t.Errorf("started at %v, want %v", d.at, want)
	}
}

// TC-001, TC-002, TC-003, TC-011, TC-012, TC-013, TC-021, LC-001: a backlog
// starts as early as the strategy, the spacing and the quota allow, also while
// draining.
func TestThroughputPacesABacklog(t *testing.T) {
	for _, test := range []struct {
		name     string
		strategy limitful.ThroughputStrategy
		options  []limitful.ThroughputOption
		starts   []time.Duration // of five jobs submitted after 600ms, in ms
	}{
		{"fixed window", limitful.FixedWindow(), nil, []time.Duration{600, 600, 1000, 1000, 2000}},
		{"sliding window", limitful.SlidingWindow(), nil, []time.Duration{600, 600, 1600, 1600, 2600}},
		{"token bucket", limitful.TokenBucket(3), nil, []time.Duration{600, 600, 600, 1100, 1600}},
		{
			"smooth", limitful.TokenBucket(9),
			[]limitful.ThroughputOption{limitful.WithSmooth(true)},
			[]time.Duration{600, 1100, 1600, 2100, 2600},
		},
		{
			"spacing", limitful.FixedWindow(),
			[]limitful.ThroughputOption{limitful.WithMinimumStartSpacing(300 * ms)},
			[]time.Duration{600, 900, 1200, 1500, 2000},
		},
		{
			"refill", limitful.TokenBucket(9),
			[]limitful.ThroughputOption{limitful.WithQuota(limitful.RefillQuota(2, 1, 400*ms))},
			[]time.Duration{600, 600, 800, 1200, 1600},
		},
		{
			"reset", limitful.TokenBucket(9),
			[]limitful.ThroughputOption{limitful.WithQuota(limitful.ResetQuota(2, 400*ms))},
			[]time.Duration{600, 600, 800, 800, 1200},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newThroughput(t, 2, time.Second, test.strategy, test.options...)
				d := newDiary()
				<-time.After(600 * ms)
				for range 5 {
					go func() { wantNil(t, c.Do(t.Context(), d.note(""))) }()
				}
				synctest.Wait()
				c.Close(limitful.Drain)
				for i := range test.starts {
					test.starts[i] *= ms
				}
				d.wantTimes(t, test.starts...)
			})
		})
	}
}

// TC-004: what the constructor refuses, by name.
func TestThroughputRefusesInvalidConfiguration(t *testing.T) {
	window := limitful.FixedWindow()
	shared := limitful.WithSynchronization(struct{ limitful.SynchronizationScope }{})
	for _, test := range []struct {
		setting  string
		limit    int
		per      time.Duration
		strategy limitful.ThroughputStrategy
		options  []limitful.ThroughputOption
	}{
		{"limit", 0, time.Second, window, nil},
		{"per", 1, 0, window, nil},
		{"strategy", 1, time.Second, limitful.ThroughputStrategy{}, nil},
		{"strategy", 1, time.Second, limitful.TokenBucket(0), nil},
		{"WithQuota", 1, time.Second, window, []limitful.ThroughputOption{limitful.WithQuota(limitful.Quota{})}},
		{"WithOverflow", 1, time.Second, window, []limitful.ThroughputOption{limitful.WithOverflow(limitful.Wait)}},
		{"WithMaxWaiting", 1, time.Second, window, []limitful.ThroughputOption{limitful.WithMaxWaiting(1)}},
		{"WithQuota", 1, time.Second, window, []limitful.ThroughputOption{shared, limitful.WithQuota(limitful.ManualQuota(1))}},
		{"WithMinimumStartSpacing", 1, time.Second, window, []limitful.ThroughputOption{shared, limitful.WithMinimumStartSpacing(1)}},
		{"WithSmooth", 1, time.Second, window, []limitful.ThroughputOption{shared, limitful.WithSmooth(true)}},
		{"WithSynchronization", 1, time.Second, window, []limitful.ThroughputOption{shared}},
	} {
		c, err := limitful.NewThroughputController(test.limit, test.per, test.strategy, test.options...)
		if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.setting+": ") {
			t.Errorf("got %v, want a refusal of %s", err, test.setting)
		}
	}
}

// TC-007, TC-008, JO-006, JO-007: a cost that is not positive, or that could
// never be available at once, is refused before it takes a place in the queue.
func TestThroughputRefusesImpossibleCosts(t *testing.T) {
	quota := func(q limitful.Quota) []limitful.ThroughputOption {
		return []limitful.ThroughputOption{limitful.WithQuota(q)}
	}
	for _, test := range []struct {
		strategy limitful.ThroughputStrategy
		options  []limitful.ThroughputOption
		most     int
	}{
		{limitful.FixedWindow(), nil, 5},
		{limitful.SlidingWindow(), nil, 5},
		{limitful.TokenBucket(3), nil, 3},
		{limitful.TokenBucket(8), nil, 8},
		{limitful.FixedWindow(), quota(limitful.ResetQuota(4, time.Second)), 4},
		{limitful.FixedWindow(), quota(limitful.ManualQuota(5)), 5},
	} {
		c := newThroughput(t, 5, time.Second, test.strategy, test.options...)
		for _, cost := range []int{0, -1, math.MinInt, test.most + 1, math.MaxInt} {
			job := limitful.JobOptions{Cost: &cost}
			wantRefusal(t, c.DoWith(t.Context(), job, mustNotRun(t)), limitful.ErrInvalidJobOptions, "")
			if _, ok := c.EstimatedStartAt(job); ok || c.CanStartNow(job) {
				t.Errorf("cost %d: the queries say that it can start", cost)
			}
		}
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: &test.most}, nothing))
		c.Close(limitful.Drain)
	}
}

// TC-005, TC-006, JO-005: a job costs one credit, or what it says at
// submission. Neither success nor failure nor cancellation gives that back.
func TestThroughputSpendsOncePerStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 5, time.Second, limitful.FixedWindow())
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))
		if err := c.Do(t.Context(), func(context.Context) error { return errors.New("declined") }); err == nil {
			t.Error("the failure got lost")
		}
		ctx, cancel := context.WithCancel(t.Context())
		err := c.DoWith(ctx, limitful.JobOptions{Cost: new(2)}, func(context.Context) error { cancel(); return nil })
		wantRefusal(t, err, limitful.ErrCancelled, limitful.Executing)
		if !c.CanStartNow(limitful.JobOptions{}) || c.CanStartNow(limitful.JobOptions{Cost: new(2)}) {
			t.Error("want exactly one of five credits left")
		}

		// The cost of a queued job does not follow the caller's variable.
		d, cost := newDiary(), 2
		queued := d.enqueue(t, c, "two", limitful.JobOptions{Cost: &cost})
		cost = 5
		if got := c.Snapshot().QueuedCost; got != 2 {
			t.Errorf("queued cost %d, want 2", got)
		}
		wantNil(t, <-queued)
		if !c.CanStartNow(limitful.JobOptions{Cost: new(3)}) {
			t.Error("the queued job did not cost 2")
		}
	})
}

// TC-014, TC-015, QA-008, QA-009, JO-020: a job that leaves the queue never
// runs and spends nothing.
func TestThroughputSpendsNothingWithoutAStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 2, time.Second, limitful.FixedWindow(), limitful.WithQueueWaitTimeout(900*ms))
		defer c.Close(limitful.Drain)
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: new(2)}, nothing))

		ctx, cancel := context.WithCancel(t.Context())
		cancelled := submit(ctx, c, mustNotRun(t))
		expired := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		cancel()
		wantRefusal(t, <-cancelled, limitful.ErrCancelled, limitful.Queued)
		wantRefusal(t, <-expired, limitful.ErrTimedOut, limitful.QueueWait)
		<-time.After(100 * ms)
		if !c.CanStartNow(limitful.JobOptions{Cost: new(2)}) {
			t.Error("the next window is not untouched")
		}
	})
}

// TC-016, JO-009, JO-010: priority changes the order and nothing else. An
// expensive job at the front is not overtaken by a cheap one behind it.
func TestThroughputKeepsTheOrderOfTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 3, time.Second, limitful.FixedWindow())
		d := newDiary()
		d.enqueue(t, c, "first", limitful.JobOptions{Cost: new(2)})
		d.enqueue(t, c, "expensive", limitful.JobOptions{Cost: new(3)})
		d.enqueue(t, c, "cheap", limitful.JobOptions{})
		d.enqueue(t, c, "urgent", limitful.JobOptions{Priority: 5, Cost: new(2)})
		c.Close(limitful.Drain)
		d.wantNames(t, "first", "urgent", "expensive", "cheap")
		d.wantTimes(t, 0, time.Second, 2*time.Second, 3*time.Second)
	})
}

// TC-019, TC-024, QA-016: however many jobs wait, one wake-up is armed, and
// none when nothing waits or after a shutdown.
func TestThroughputArmsOneWakeUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		c := newThroughput(t, 2, time.Second, limitful.SlidingWindow(), limitful.WithClock(clock))
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers before the first job", n)
		}
		var outcomes []<-chan error
		for range 6 {
			outcomes = append(outcomes, submit(t.Context(), c, nothing))
			synctest.Wait()
		}
		for _, left := range []int{4, 2, 0} {
			want := min(left, 1)
			if s, n := c.Snapshot(), clock.Pending(); s.Queued != left || n != want {
				t.Errorf("%d queued and %d timers, want %d and %d", s.Queued, n, left, want)
			}
			clock.Advance(time.Second)
			synctest.Wait()
		}
		for _, outcome := range outcomes {
			wantNil(t, <-outcome)
		}
		c.Close(limitful.Drain)
		wantRefusal(t, c.Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers after the shutdown", n)
		}
	})
}

// TC-020, JO-015: functions and observers may call the queries and submit.
func TestThroughputCallbacksMayReenter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var c *limitful.ThroughputController
		ask := func() {
			c.Snapshot()
			c.CanStartNow(limitful.JobOptions{})
			c.EstimatedStartAt(limitful.JobOptions{})
		}
		c = newThroughput(t, 2, time.Second, limitful.FixedWindow(),
			limitful.WithQuota(limitful.ManualQuota(3)), limitful.WithObserver(func(limitful.Event) { ask() }))
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), func(ctx context.Context) error {
			ask()
			wantNil(t, c.AdjustQuota(1))
			return c.Do(ctx, nothing)
		}))
	})
}

// TC-022, LC-002, LC-003, LC-010: a backlog can be cancelled during a drain.
// Work that has started may finish.
func TestThroughputCancelPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 1, time.Hour, limitful.FixedWindow(),
			limitful.WithObserver(events.observe), limitful.WithGracefulShutdownPeriod(time.Minute))
		running := hold(t.Context(), c)
		queued := []<-chan error{submit(t.Context(), c, mustNotRun(t)), submit(t.Context(), c, mustNotRun(t))}
		synctest.Wait()
		go c.Close(limitful.Drain)
		synctest.Wait()
		go c.Close(limitful.CancelPending)
		for _, outcome := range queued {
			err := <-outcome
			wantRefusal(t, err, limitful.ErrCancelled, limitful.Queued)
			if !errors.Is(err, limitful.ErrClosed) {
				t.Errorf("%v does not name the shutdown", err)
			}
		}
		running.finish(nil)
		wantNil(t, <-running.outcome)
		<-c.Done()
		if done, spent := len(events.of(limitful.ItemComplete)), len(events.of(limitful.CreditsSpent)); done != 3 || spent != 1 {
			t.Errorf("%d outcomes and %d starts announced, want 3 and 1", done, spent)
		}
	})
}

// TC-023: nothing but the rate bounds the jobs in flight.
func TestThroughputLetsSlowJobsPileUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 2, time.Second, limitful.SlidingWindow())
		defer c.Close(limitful.Drain)
		var jobs []*heldJob
		for range 6 {
			jobs = append(jobs, hold(t.Context(), c))
		}
		if n := c.Snapshot().InFlight; n != 6 {
			t.Errorf("%d in flight, want 6", n)
		}
		for _, job := range jobs {
			job.finish(nil)
			wantNil(t, <-job.outcome)
		}
	})
}

// JO-018: a start that the rate rules out is refused at submission. Jobs ahead
// do not rule one out, because they may be cancelled, and neither does an empty
// quota.
func TestThroughputRefusesDeadlinesItCannotMeet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 1, time.Second, limitful.SlidingWindow(), limitful.WithQuota(limitful.ManualQuota(1)))
		defer c.Close(limitful.CancelPending)
		d := newDiary()
		wantNil(t, c.Do(t.Context(), nothing))
		within := func(d time.Duration) limitful.JobOptions {
			return limitful.JobOptions{Deadline: time.Now().Add(d)}
		}
		err := c.DoWith(t.Context(), within(time.Second-1), mustNotRun(t))
		wantRefusal(t, err, limitful.ErrDeadlineUnreachable, "")

		ctx, cancel := context.WithCancel(t.Context())
		ahead := submit(ctx, c, mustNotRun(t))
		synctest.Wait()
		possible := d.enqueue(t, c, "possible", within(time.Second))
		cancel()
		wantRefusal(t, <-ahead, limitful.ErrCancelled, limitful.Queued)
		wantNil(t, c.AdjustQuota(1))
		wantNil(t, <-possible)
		d.wantTimes(t, time.Second)
	})
}

// JO-018: the proof counts the cost of the job itself.
func TestThroughputDeadlineProofCountsTheCost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 2, time.Second, limitful.SlidingWindow())
		defer c.Close(limitful.Drain)
		wantNil(t, c.Do(t.Context(), nothing))
		soon := time.Now().Add(time.Second / 2)
		err := c.DoWith(t.Context(), limitful.JobOptions{Cost: new(2), Deadline: soon}, mustNotRun(t))
		wantRefusal(t, err, limitful.ErrDeadlineUnreachable, "")
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Deadline: soon}, nothing))
	})
}

// The snapshot tells what is left without an event, also after time has brought
// credits back and nothing has happened since.
func TestThroughputSnapshotOfCredits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 5, time.Second, limitful.FixedWindow(),
			limitful.WithMinimumStartSpacing(time.Second), limitful.WithQuota(limitful.ManualQuota(7)))
		defer c.Close(limitful.CancelPending)
		want := func(when string, credits, balance int) {
			t.Helper()
			if s := c.Snapshot(); s.CreditsLeft != credits || s.QuotaBalance != balance {
				t.Errorf("%s: %d credits and a balance of %d, want %d and %d",
					when, s.CreditsLeft, s.QuotaBalance, credits, balance)
			}
		}
		want("new", 5, 7)
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: new(3)}, nothing))
		want("after a start", 2, 4)
		<-time.After(time.Second)
		want("in the next window", 4, 4)
		wantNil(t, c.AdjustQuota(10))
		want("after an addition", 5, 14)
		wantNil(t, c.AdjustQuota(-14))
		want("after taking all away", 0, 0)

		free := newThroughput(t, 5, time.Second, limitful.TokenBucket(8))
		defer free.Close(limitful.Drain)
		if s := free.Snapshot(); s.CreditsLeft != 8 || s.QuotaBalance != 0 {
			t.Errorf("without a quota: %+v", s)
		}
	})
}

// An observer that leaves through runtime.Goexit ends the goroutine of Close
// and not the shutdown.
func TestThroughputCloseSurvivesAnObserverThatLeaves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 1, time.Hour, limitful.FixedWindow(),
			limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		stream := c.Subscribe(8)
		running := hold(t.Context(), c)
		queued := submit(t.Context(), c, mustNotRun(t))
		synctest.Wait()
		returned := false
		go func() {
			c.Close(limitful.CancelPending)
			returned = true
		}()
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
		running.finish(nil)
		<-c.Done()
		synctest.Wait()
		if returned {
			t.Error("the observer did not leave on the goroutine of Close")
		}
		for range stream.Events { // ends, because the stream is closed
		}
		c.Close(limitful.Drain) // returns at once
	})
}

// OB-001, OB-004, JO-003: credits and delays are announced with the job they
// belong to, and the snapshot describes the rate.
func TestThroughputAnnouncesCreditsAndDelays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 5, time.Second, limitful.FixedWindow(),
			limitful.WithQuota(limitful.ManualQuota(6)), limitful.WithObserver(events.observe))
		stream := c.Subscribe(1)
		d := newDiary()
		view := limitful.Named(c, "export")
		a := d.enqueue(t, view, "a", limitful.JobOptions{ID: "a", Cost: new(3)})
		b := d.enqueue(t, view, "b", limitful.JobOptions{ID: "b", Cost: new(3)})
		s := c.Snapshot()
		want := limitful.CapacitySnapshot{Nominal: 5, Effective: 5, Minimum: 1, Maximum: 5}
		if s.Queued != 1 || s.QueuedCost != 3 || s.CapacitySnapshot != want {
			t.Errorf("snapshot %+v", s)
		}
		wantNil(t, <-a)
		wantNil(t, <-b)
		synctest.Wait() // credits may be announced after the outcome

		spent := events.of(limitful.CreditsSpent)
		if len(spent) != 2 || spent[0].JobID != "a" || spent[0].Size != 3 || spent[0].Current != 2 ||
			spent[1].JobID != "b" || spent[1].Size != 3 || spent[1].Current != 0 || spent[1].TaskName != "export" {
			t.Errorf("credits announced as %+v", spent)
		}
		delayed := events.of(limitful.EligibilityDelayed)
		if len(delayed) != 1 || delayed[0].JobID != "b" || delayed[0].Duration != time.Second || delayed[0].TaskName != "export" {
			t.Errorf("delays announced as %+v", delayed)
		}

		c.Close(limitful.Drain)
		if e := <-stream.Events; e.JobID != "a" || stream.Dropped() == 0 {
			t.Errorf("the stream began with %+v and dropped %d", e, stream.Dropped())
		}
		if _, open := <-stream.Events; open {
			t.Error("the stream is open after the shutdown")
		}
	})
}

// OB-001: Close waits until the credits of every start and every delay are
// announced, so that no subscription misses one and no observer is called later.
func TestThroughputCloseWaitsForItsAnnouncements(t *testing.T) {
	for _, slow := range []struct {
		kind limitful.EventKind
		job  string // the event about it takes long
	}{{limitful.CreditsSpent, "c"}, {limitful.EligibilityDelayed, "c"}} {
		bubble(slow.kind.String(), t, func(t *testing.T) {
			release := make(chan struct{})
			var closed atomic.Bool
			c := newThroughput(t, 2, time.Second, limitful.FixedWindow(), limitful.WithObserver(func(e limitful.Event) {
				if e.Kind == slow.kind && e.JobID == slow.job {
					<-release
				}
				if closed.Load() {
					t.Errorf("%v of %s was announced after Close", e.Kind, e.JobID)
				}
			}))
			stream := c.Subscribe(64)
			for _, id := range []string{"a", "b", "c", "d"} {
				submitWith(t.Context(), c, limitful.JobOptions{ID: id}, nothing)
				synctest.Wait()
			}
			returned := closingAny(c, limitful.Drain)
			time.Sleep(time.Minute) // c and d have started together and ended
			synctest.Wait()
			if isClosed(returned) {
				closed.Store(true)
				t.Error("Close returned while the observer was still inside an event")
			}
			close(release)
			<-returned
			closed.Store(true)
			synctest.Wait()
			got := map[limitful.EventKind]int{}
			for e := range stream.Events {
				got[e.Kind]++
			}
			if got[limitful.CreditsSpent] != 4 || got[limitful.EligibilityDelayed] != 1 {
				t.Errorf("the subscription got %v", got)
			}
		})
	}
}

// JO-029: every wrapper option works with a throughput controller.
func TestThroughputRefusesQueuedDuplicates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow())
		defer c.Close(limitful.Drain)
		send := limitful.WrapDo(c, func(context.Context, string) error { return nil },
			limitful.WithDeduplicateBy(func(s string) string { return s }))
		wantNil(t, send(t.Context(), "a"))
		first := make(chan error, 1)
		go func() { first <- send(t.Context(), "a") }()
		synctest.Wait()
		wantRefusal(t, send(t.Context(), "a"), limitful.ErrAlreadyQueued, "")
		wantNil(t, <-first)
	})
}

// JO-031, JO-036: calls that share a job spend its credits once.
func TestThroughputSharesOneJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 2, time.Second, limitful.FixedWindow(), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		load := limitful.Wrap(c, func(_ context.Context, s string) (string, error) {
			<-time.After(ms)
			return s + "!", nil
		}, limitful.WithShareJobBy(func(s string) string { return s }))
		var calls sync.WaitGroup
		for range 3 {
			calls.Go(func() {
				if got, err := load(t.Context(), "a"); got != "a!" || err != nil {
					t.Errorf("got %q, %v", got, err)
				}
			})
		}
		calls.Wait()
		if joined, spent := len(events.of(limitful.CallCoalesced)), len(events.of(limitful.CreditsSpent)); joined != 2 || spent != 1 {
			t.Errorf("%d calls joined and %d jobs spent credits, want 2 and 1", joined, spent)
		}
	})
}
