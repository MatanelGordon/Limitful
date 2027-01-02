package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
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

var errProbeSource = errors.New("offline")

// mustProbe builds a probe that the test closes when it ends.
func mustProbe[T any](t *testing.T, read func(context.Context) (T, error), every time.Duration, options ...limitful.ProbeOption) *limitful.Probe[T] {
	t.Helper()
	p, err := limitful.NewProbe(read, every, options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// readings returns a read function that plays script once, one step for each
// refresh, and then repeats its last step. An error step fails the refresh.
func readings(script ...any) func(context.Context) (int, error) {
	next := 0
	return func(context.Context) (int, error) {
		step := script[min(next, len(script)-1)]
		next++
		if err, failed := step.(error); failed {
			return -1, err
		}
		return step.(int), nil
	}
}

// probeEventLog is an observer that keeps every event.
type probeEventLog struct {
	mu     sync.Mutex
	events []limitful.Event
}

func (l *probeEventLog) observe(e limitful.Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *probeEventLog) all() []limitful.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

func probeSignalOpen(signal <-chan struct{}) bool {
	select {
	case <-signal:
		return false
	default:
		return true
	}
}

// PB-001: a probe without a successful refresh reports absence, not a zero
// value, also after a failure.
func TestProbeHasNoValueBeforeTheFirstSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		p := mustProbe(t, func(context.Context) (int, error) { <-release; return 7, errProbeSource }, time.Minute)
		if v, ok := p.Current(); v != 0 || ok {
			t.Errorf("current = %d, %t", v, ok)
		}
		if s := p.Snapshot(); s != (limitful.ProbeSnapshot[int]{}) {
			t.Errorf("snapshot during the first refresh: %+v", s)
		}
		close(release)
		synctest.Wait()
		if v, ok := p.Current(); v != 0 || ok {
			t.Errorf("current after a failure = %d, %t", v, ok)
		}
		s := p.Snapshot()
		if s.Value != 0 || s.HasValue || s.IsFresh || s.Generation != 0 || !s.LastSuccessfulAt.IsZero() {
			t.Errorf("snapshot after a failure: %+v", s)
		}
		if !errors.Is(s.LastFailure, errProbeSource) || !s.LastAttemptAt.Equal(time.Now()) {
			t.Errorf("failure is not recorded: %+v", s)
		}
		if h := p.History(); len(h) != 0 {
			t.Errorf("history %v", h)
		}
	})
}

// PB-002: construction starts the first refresh without waiting an interval.
func TestProbeRefreshesAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := mustProbe(t, readings(4), time.Hour)
		synctest.Wait()
		if v, ok := p.Current(); v != 4 || !ok || !time.Now().Equal(start) {
			t.Errorf("current = %d, %t after %v", v, ok, time.Since(start))
		}
	})
}

// PB-003: a success publishes the value, both times and a new generation, and
// clears the last failure.
// PB-004: a failure updates only the attempt and the failure.
// PB-005: the last good value survives failures and staleness.
func TestProbePublishesSuccessAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		next := readings(9, errProbeSource, 0)
		p := mustProbe(t, func(ctx context.Context) (int, error) {
			time.Sleep(100 * time.Millisecond)
			return next(ctx)
		}, time.Second, limitful.WithFreshFor(time.Second))
		start := time.Now()
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		first := p.Snapshot()
		if first.Value != 9 || !first.HasValue || !first.IsFresh || first.Generation != 1 || first.LastFailure != nil ||
			!first.LastAttemptAt.Equal(start) || !first.LastSuccessfulAt.Equal(start.Add(100*time.Millisecond)) {
			t.Errorf("after a success: %+v", first)
		}

		time.Sleep(1100 * time.Millisecond) // the interval and the second read
		synctest.Wait()
		second := p.Snapshot()
		if !errors.Is(second.LastFailure, errProbeSource) || !second.LastAttemptAt.Equal(start.Add(1100*time.Millisecond)) {
			t.Errorf("failure is not recorded: %+v", second)
		}
		if second.Value != 9 || !second.HasValue || second.Generation != 1 ||
			!second.LastSuccessfulAt.Equal(first.LastSuccessfulAt) {
			t.Errorf("a failure changed the last success: %+v", second)
		}
		if second.IsFresh {
			t.Error("still fresh past the allowance")
		}
		if v, ok := p.Current(); v != 9 || !ok {
			t.Errorf("current = %d, %t", v, ok)
		}

		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		third := p.Snapshot()
		if third.Value != 0 || !third.HasValue || !third.IsFresh || third.Generation != 2 || third.LastFailure != nil {
			t.Errorf("after recovery: %+v", third)
		}
		// OB-005: a held snapshot does not change as the probe goes on.
		if first.Value != 9 || first.Generation != 1 || second.LastFailure == nil {
			t.Errorf("held snapshots changed: %+v, %+v", first, second)
		}
	})
}

// PB-006: freshness is computed at the time of the call and ends exactly when
// the value is as old as the allowance.
func TestProbeFreshnessEndsAtItsBoundary(t *testing.T) {
	const every = 10 * time.Second
	for name, test := range map[string]struct {
		options []limitful.ProbeOption
		fresh   time.Duration
	}{
		"default":  {nil, 3 * every},
		"explicit": {[]limitful.ProbeOption{limitful.WithFreshFor(1500 * time.Millisecond)}, 1500 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := mustProbe(t, readings(1, errProbeSource), every, test.options...)
				synctest.Wait()
				time.Sleep(test.fresh - time.Nanosecond)
				if s := p.Snapshot(); !s.IsFresh || s.Generation != 1 {
					t.Errorf("just before the boundary: %+v", s)
				}
				time.Sleep(time.Nanosecond)
				if s := p.Snapshot(); s.IsFresh || !s.HasValue {
					t.Errorf("at the boundary: %+v", s)
				}
			})
		})
	}
}

func TestProbeDefaultFreshnessDoesNotOverflow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := mustProbe(t, readings(1), math.MaxInt64)
		synctest.Wait()
		time.Sleep(time.Hour)
		if !p.Snapshot().IsFresh {
			t.Error("stale within the first of three intervals")
		}
	})
}

// PB-007: a slow read never overlaps another one.
// PB-008: the intervals that pass during it lead to one refresh, one interval
// after it ends.
// PB-009: by default the read's context is cancelled after one interval.
func TestProbeWaitsForAReadThatIgnoresItsContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var running, peak atomic.Int32
		var startedAt []time.Duration
		var cause error
		var cancelledAfter time.Duration
		p := mustProbe(t, func(ctx context.Context) (int, error) {
			peak.Store(max(peak.Load(), running.Add(1)))
			defer running.Add(-1)
			startedAt = append(startedAt, time.Since(start))
			if len(startedAt) > 1 {
				return 2, nil
			}
			<-ctx.Done()
			cause, cancelledAfter = context.Cause(ctx), time.Since(start)
			time.Sleep(4500 * time.Millisecond) // until 5.5 s
			return 0, ctx.Err()
		}, time.Second)

		time.Sleep(6400 * time.Millisecond)
		synctest.Wait()
		if cause != limitful.ErrTimedOut || cancelledAfter != time.Second {
			t.Errorf("cancelled after %v: %v", cancelledAfter, cause)
		}
		failure := p.Snapshot().LastFailure
		if e, ok := errors.AsType[*limitful.Error](failure); !ok || e.Kind != limitful.ErrTimedOut ||
			e.Stage != limitful.Execution || !errors.Is(failure, context.Canceled) {
			t.Errorf("failure: %v", failure)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		want := []time.Duration{0, 6500 * time.Millisecond}
		if !slices.Equal(startedAt, want) || peak.Load() != 1 {
			t.Errorf("reads started at %v, want %v; peak %d", startedAt, want, peak.Load())
		}
		if v, _ := p.Current(); v != 2 {
			t.Errorf("current = %d", v)
		}
	})
}

// PB-009: WithRefreshTimeout replaces the default. A reading that still
// arrives counts.
func TestProbeRefreshTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		p := mustProbe(t, func(ctx context.Context) (time.Duration, error) {
			<-ctx.Done()
			return time.Since(start), nil
		}, time.Hour, limitful.WithRefreshTimeout(2*time.Second))
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if s := p.Snapshot(); s.Value != 2*time.Second || s.Generation != 1 || s.LastFailure != nil {
			t.Errorf("snapshot %+v", s)
		}
	})
}

// A refresh that ended in time does not leave its timeout armed.
func TestProbeDisarmsTheTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		mustProbe(t, readings(1), time.Minute, limitful.WithClock(clock))
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Errorf("%d timers pending, want only the next refresh", n)
		}
	})
}

// PB-010: concurrent readers see complete states only. The fields of every
// state agree with each other, so a mix of two states is visible.
func TestProbeReadersNeverSeeAPartialState(t *testing.T) {
	type pair struct{ a, b uint64 }
	var n uint64
	p := mustProbe(t, func(context.Context) (pair, error) {
		n++
		if n%3 == 0 {
			return pair{n, 0}, errProbeSource
		}
		good := n - n/3
		return pair{good, good}, nil
	}, time.Microsecond, limitful.WithHistoryCapacity(3), limitful.WithRefreshTimeout(time.Hour))

	var group sync.WaitGroup
	for reader := range 4 {
		group.Go(func() {
			for {
				changed := p.Changed()
				s := p.Snapshot()
				if s.Value != (pair{s.Generation, s.Generation}) || s.HasValue != (s.Generation > 0) {
					t.Errorf("partial state %+v", s)
					return
				}
				h := p.History()
				for i, sample := range h {
					if sample.Value.a != sample.Generation || sample.Generation != h[0].Generation+uint64(i) {
						t.Errorf("partial history %+v", h)
						return
					}
				}
				if s.Generation >= 100 {
					return
				}
				if reader%2 == 0 { // the others spin, to read during a publication
					<-changed
				}
			}
		})
	}
	group.Wait()
}

// PB-011: read runs outside every lock of the probe and may use the probe.
func TestProbeCanBeReadFromItsOwnRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var p atomic.Pointer[limitful.Probe[int]]
		ready := make(chan struct{})
		p.Store(mustProbe(t, func(context.Context) (int, error) {
			<-ready
			p.Load().Changed()
			return p.Load().Snapshot().Value + len(p.Load().History()) + 1, nil
		}, time.Second))
		close(ready)
		time.Sleep(1500 * time.Millisecond)
		if v, _ := p.Load().Current(); v != 3 {
			t.Errorf("current = %d, want 3", v)
		}
	})
}

// PB-012: a probe keeps one reading by default.
// PB-013: a configured history keeps the latest N, oldest first; failures do
// not enter it.
func TestProbeHistoryIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		script := []any{1, 2, errProbeSource, 3, 4}
		one := mustProbe(t, readings(script...), time.Second)
		three := mustProbe(t, readings(script...), time.Second, limitful.WithHistoryCapacity(3))
		synctest.Wait()
		first := three.History()
		time.Sleep(4500 * time.Millisecond)
		if h := one.History(); len(h) != 1 || h[0].Value != 4 {
			t.Errorf("default history %+v", h)
		}
		want := []limitful.ProbeSample[int]{
			{Value: 2, SampledAt: start.Add(time.Second), Generation: 2},
			{Value: 3, SampledAt: start.Add(3 * time.Second), Generation: 3},
			{Value: 4, SampledAt: start.Add(4 * time.Second), Generation: 4},
		}
		sameSample := func(a, b limitful.ProbeSample[int]) bool {
			return a.Value == b.Value && a.Generation == b.Generation && a.SampledAt.Equal(b.SampledAt)
		}
		got := three.History()
		if !slices.EqualFunc(got, want, sameSample) {
			t.Errorf("history %+v, want %+v", got, want)
		}
		got[0].Value = 99
		if h := three.History(); h[0].Value != 2 {
			t.Error("a caller changed the history")
		}
		if len(first) != 1 || first[0].Value != 1 {
			t.Errorf("a held history changed: %+v", first)
		}
	})
}

// PB-014: invalid settings fail construction and name the setting.
func TestProbeRejectsInvalidConfig(t *testing.T) {
	read := readings(1)
	for _, test := range []struct {
		want    string
		read    func(context.Context) (int, error)
		every   time.Duration
		options []limitful.ProbeOption
	}{
		{"read: must not be nil", nil, time.Second, nil},
		{"every: must be positive, got 0s", read, 0, nil},
		{"every: must be positive, got -1s", read, -time.Second, nil},
		{"WithHistoryCapacity: must be positive, got 0", read, time.Second, []limitful.ProbeOption{limitful.WithHistoryCapacity(0)}},
		{"WithFreshFor: must be positive", read, time.Second, []limitful.ProbeOption{limitful.WithFreshFor(0)}},
	} {
		p, err := limitful.NewProbe(test.read, test.every, test.options...)
		if p != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.want) {
			t.Errorf("want %q, got %v, %v", test.want, p, err)
		}
	}
}

// A read that panics or ends its goroutine is a failed refresh, and the probe
// goes on.
func TestProbeSurvivesABrokenRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		p := mustProbe(t, func(context.Context) (int, error) {
			n++
			switch n {
			case 1:
				panic("boom")
			case 2:
				runtime.Goexit()
			}
			return n, nil
		}, time.Second)
		synctest.Wait()
		failure := p.Snapshot().LastFailure
		if _, ok := errors.AsType[*limitful.TaskError](failure); !ok {
			t.Errorf("after a panic: %v", failure)
		}
		if e, ok := errors.AsType[*limitful.PanicError](failure); !ok || e.Value != "boom" || len(e.Stack) == 0 {
			t.Errorf("after a panic: %v", failure)
		}
		time.Sleep(1500 * time.Millisecond)
		failure = p.Snapshot().LastFailure
		if _, ok := errors.AsType[*limitful.TaskError](failure); !ok || !strings.Contains(failure.Error(), "Goexit") {
			t.Errorf("after Goexit: %v", failure)
		}
		time.Sleep(time.Second)
		if v, _ := p.Current(); v != 3 {
			t.Errorf("current = %d", v)
		}
	})
}

// Every reader is woken by a publication, also by one that happened between
// Changed and Snapshot.
func TestProbeChangedWakesEveryReader(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ready := make(chan struct{})
		next := readings(1, errProbeSource)
		p := mustProbe(t, func(ctx context.Context) (int, error) { <-ready; return next(ctx) }, time.Second)
		before := p.Changed()
		if p.Snapshot().HasValue || !probeSignalOpen(before) {
			t.Error("published before the first read ended")
		}
		close(ready)
		synctest.Wait()
		if probeSignalOpen(before) {
			t.Error("the first reading woke nobody")
		}
		woken := make(chan time.Duration, 3)
		for range 3 {
			go func() {
				start := time.Now()
				<-p.Changed()
				woken <- time.Since(start)
			}()
		}
		time.Sleep(1500 * time.Millisecond)
		for range 3 {
			if after := <-woken; after != time.Second {
				t.Errorf("woken after %v, want the failed refresh at 1s", after)
			}
		}
		if !probeSignalOpen(p.Changed()) {
			t.Error("signalled without a change")
		}
	})
}

// OB-001, OB-004: every refresh emits Refreshed, a failed one also Failed, and
// an observer already sees the new snapshot.
// OB-003: a panicking observer does not stop the probe.
func TestProbeEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var log probeEventLog
		var p atomic.Pointer[limitful.Probe[int]]
		ready := make(chan struct{})
		next := readings(5, errProbeSource)
		p.Store(mustProbe(t, func(ctx context.Context) (int, error) {
			<-ready
			time.Sleep(200 * time.Millisecond)
			return next(ctx)
		}, time.Second, limitful.WithObserver(func(e limitful.Event) {
			log.observe(e)
			if s := p.Load().Snapshot(); s.LastFailure != e.Err {
				t.Errorf("event %+v beside snapshot %+v", e, s)
			}
			panic("observer")
		})))
		sub := p.Load().Subscribe(8)
		close(ready)
		start := time.Now()
		time.Sleep(1500 * time.Millisecond)
		p.Load().Close()

		events := log.all()
		if len(events) != 3 {
			t.Fatalf("events %+v", events)
		}
		failure := p.Load().Snapshot().LastFailure
		for i, want := range []limitful.Event{
			{Kind: limitful.Refreshed, OccurredAt: start.Add(200 * time.Millisecond), Duration: 200 * time.Millisecond},
			{Kind: limitful.Refreshed, OccurredAt: start.Add(1400 * time.Millisecond), Duration: 200 * time.Millisecond, Err: failure},
			{Kind: limitful.Failed, OccurredAt: start.Add(1400 * time.Millisecond), Duration: 200 * time.Millisecond, Reason: "refresh", Err: failure},
		} {
			want.ControllerID = events[0].ControllerID
			if !strings.HasPrefix(want.ControllerID, "probe-") || !want.OccurredAt.Equal(events[i].OccurredAt) {
				t.Errorf("event %d: %+v", i, events[i])
			}
			want.OccurredAt = events[i].OccurredAt
			if events[i] != want {
				t.Errorf("event %d: %+v, want %+v", i, events[i], want)
			}
		}
		// Each of the three events is followed by the report of the panic.
		count := 0
		for range sub.Events {
			count++
		}
		if count != 6 || sub.Dropped() != 0 {
			t.Errorf("subscription got %d events, dropped %d", count, sub.Dropped())
		}
	})
}

// OB-012: a full subscription loses events and counts them; it never delays a
// refresh.
func TestProbeIsNotDelayedByASlowSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := mustProbe(t, readings(1), time.Second)
		synctest.Wait()
		sub := p.Subscribe(1)
		time.Sleep(3500 * time.Millisecond)
		if g := p.Snapshot().Generation; g != 4 || sub.Dropped() != 2 {
			t.Errorf("generation %d, dropped %d", g, sub.Dropped())
		}
	})
}

// Close between two refreshes ends the schedule and keeps the last value.
func TestProbeCloseWhileIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		p := mustProbe(t, func(context.Context) (int, error) { n++; return n, nil }, time.Second)
		sub := p.Subscribe(1)
		time.Sleep(500 * time.Millisecond)
		if !probeSignalOpen(p.Done()) {
			t.Error("done before Close")
		}
		p.Close()
		if probeSignalOpen(p.Done()) {
			t.Error("not done after Close")
		}
		for range sub.Events { // ends only because Close closed it
		}
		if _, open := <-p.Subscribe(1).Events; open {
			t.Error("a subscription after Close is open")
		}
		p.Close()
		time.Sleep(time.Minute)
		if v, ok := p.Current(); v != 1 || !ok || n != 1 {
			t.Errorf("current = %d, %t after %d reads", v, ok, n)
		}
	})
}

// Close cancels a running read, waits for its end, and publishes nothing more.
func TestProbeCloseWhileReading(t *testing.T) {
	for name, outcome := range map[string]error{"failure": errProbeSource, "success": nil} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log probeEventLog
				var cause error
				n := 0
				p := mustProbe(t, func(ctx context.Context) (int, error) {
					n++
					if n == 1 {
						return 1, nil
					}
					<-ctx.Done()
					cause = context.Cause(ctx)
					time.Sleep(3 * time.Second)
					return 2, outcome
				}, time.Second, limitful.WithRefreshTimeout(time.Hour), limitful.WithObserver(log.observe))
				time.Sleep(1500 * time.Millisecond)
				before := p.Snapshot()
				start := time.Now()
				var group sync.WaitGroup
				for range 2 {
					group.Go(func() {
						p.Close()
						if d := time.Since(start); d != 3*time.Second {
							t.Errorf("Close returned after %v", d)
						}
					})
				}
				synctest.Wait()
				if !probeSignalOpen(p.Done()) {
					t.Error("done while the read runs")
				}
				group.Wait()
				if cause != limitful.ErrClosed {
					t.Errorf("cause %v", cause)
				}
				after := p.Snapshot()
				before.IsFresh, after.IsFresh = false, false
				if before != after {
					t.Errorf("Close changed %+v to %+v", before, after)
				}
				events := log.all()
				last := events[len(events)-1]
				e, ok := errors.AsType[*limitful.Error](last.Err)
				if len(events) != 2 || last.Kind != limitful.Refreshed || !ok || e.Kind != limitful.ErrCancelled ||
					e.Stage != limitful.Executing || !errors.Is(last.Err, limitful.ErrClosed) || errors.Is(last.Err, errProbeSource) != (outcome != nil) {
					t.Errorf("last of %d events: %+v", len(events), last)
				}
			})
		})
	}
}

// The same holds for a read that is already past its timeout.
func TestProbeCloseAfterTheTimeout(t *testing.T) {
	for name, outcome := range map[string]error{"failure": errProbeSource, "success": nil} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log probeEventLog
				n := 0
				p := mustProbe(t, func(ctx context.Context) (int, error) {
					n++
					if n == 1 {
						return 1, nil
					}
					<-ctx.Done() // at 2 s
					time.Sleep(3 * time.Second)
					return 2, outcome
				}, time.Second, limitful.WithObserver(log.observe))
				time.Sleep(2500 * time.Millisecond)
				before := p.Snapshot()
				p.Close()
				after := p.Snapshot()
				before.IsFresh, after.IsFresh = false, false
				if before != after {
					t.Errorf("Close changed %+v to %+v", before, after)
				}
				events := log.all()
				if len(events) != 3 || events[1].Kind != limitful.Failed || !errors.Is(events[1].Err, limitful.ErrTimedOut) ||
					events[2].Kind != limitful.Refreshed || !errors.Is(events[2].Err, limitful.ErrCancelled) {
					t.Errorf("events %+v", events)
				}
			})
		})
	}
}

// heldTimeoutClock holds the refresh that arms a timeout of an hour, just
// before it would call the read function.
type heldTimeoutClock struct {
	limitful.Clock
	release chan struct{}
}

func (c heldTimeoutClock) AfterFunc(d time.Duration, fn func()) func() bool {
	if d == time.Hour {
		<-c.release
	}
	return c.Clock.AfterFunc(d, fn)
}

// A refresh that has started but not yet called read no longer does so once
// the probe closes.
func TestProbeCloseBeforeTheReadBegins(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := heldTimeoutClock{limitfultest.NewManualClock(time.Unix(0, 0)), make(chan struct{})}
		var log probeEventLog
		p := mustProbe(t, func(context.Context) (int, error) {
			t.Error("read was called")
			return 1, nil
		}, time.Second, limitful.WithClock(clock), limitful.WithRefreshTimeout(time.Hour), limitful.WithObserver(log.observe))
		synctest.Wait()
		go p.Close()
		synctest.Wait()
		close(clock.release)
		<-p.Done()
		if s := p.Snapshot(); s != (limitful.ProbeSnapshot[int]{}) || len(log.all()) != 0 {
			t.Errorf("snapshot %+v, events %+v", s, log.all())
		}
	})
}

// OB-001: a refresh that runs out of time is reported as Failed at that
// moment, once, whatever its read does afterwards.
func TestProbeReportsATimeoutWhenItHappens(t *testing.T) {
	for name, outcome := range map[string]struct {
		late time.Duration
		err  error
	}{
		"obeys":          {0, context.Canceled},
		"late failure":   {time.Minute, errProbeSource},
		"late success":   {time.Minute, nil},
		"prompt success": {0, nil},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var log probeEventLog
				start := time.Now()
				p := mustProbe(t, func(ctx context.Context) (int, error) {
					<-ctx.Done()
					time.Sleep(outcome.late)
					return 1, outcome.err
				}, time.Hour, limitful.WithRefreshTimeout(time.Second), limitful.WithObserver(log.observe))
				sub := p.Subscribe(4)
				time.Sleep(time.Second)
				synctest.Wait()
				first := log.all()[0]
				e, ok := errors.AsType[*limitful.Error](first.Err)
				if first.Kind != limitful.Failed || first.Reason != "refresh" || first.Duration != time.Second ||
					!first.OccurredAt.Equal(start.Add(time.Second)) || !ok || e.Kind != limitful.ErrTimedOut || e.Stage != limitful.Execution {
					t.Errorf("at the timeout: %+v", first)
				}
				if outcome.late > 0 && (len(log.all()) != 1 || !p.Snapshot().LastAttemptAt.IsZero()) {
					t.Errorf("published before the read returned: %+v, %+v", p.Snapshot(), log.all())
				}
				time.Sleep(outcome.late)
				synctest.Wait()
				events := log.all()
				if len(events) != 2 || events[1].Kind != limitful.Refreshed || (events[1].Err == nil) != (outcome.err == nil) ||
					events[1].Duration != time.Second+outcome.late {
					t.Errorf("events %+v", events)
				}
				p.Close()
				var kinds []limitful.EventKind
				for e := range sub.Events {
					kinds = append(kinds, e.Kind)
				}
				if !slices.Equal(kinds, []limitful.EventKind{limitful.Failed, limitful.Refreshed}) {
					t.Errorf("subscription got %v", kinds)
				}
			})
		})
	}
}

// The observer of a timeout has returned before the probe is done.
func TestProbeCloseWaitsForTheTimeoutObserver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var observed atomic.Bool
		p := mustProbe(t, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() },
			time.Second, limitful.WithObserver(func(e limitful.Event) {
				if e.Kind == limitful.Failed {
					time.Sleep(time.Minute)
					observed.Store(true)
				}
			}))
		time.Sleep(1500 * time.Millisecond)
		p.Close()
		if !observed.Load() {
			t.Error("closed while the observer was running")
		}
	})
}

// A probe between two refreshes holds a timer and no goroutine: a bubble
// cannot end while one of its goroutines is blocked.
func TestIdleProbeHasNoGoroutine(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitful.WithClock(limitfultest.NewManualClock(time.Unix(0, 0)))
		p, err := limitful.NewProbe(readings(1), time.Second, clock)
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, ok := p.Current(); !ok {
			t.Error("no reading")
		}
		// Not closed on purpose.
	})
}

// Time passes only when the injected clock moves.
func TestProbeFollowsTheInjectedClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(500, 0))
		p := mustProbe(t, readings(1, 2), time.Second, limitful.WithClock(clock))
		synctest.Wait()
		time.Sleep(time.Hour)
		if v, _ := p.Current(); v != 1 {
			t.Errorf("refreshed by the wrong clock: %d", v)
		}
		clock.Advance(time.Second)
		synctest.Wait()
		if s := p.Snapshot(); s.Value != 2 || !s.LastSuccessfulAt.Equal(time.Unix(501, 0)) {
			t.Errorf("snapshot %+v", s)
		}
		p.Close()
		if n := clock.Pending(); n != 0 {
			t.Errorf("%d timers left after Close", n)
		}
	})
}

func TestProbeValueCanBeAnyType(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := mustProbe(t, func(context.Context) (fmt.Stringer, error) { return nil, nil }, time.Second)
		synctest.Wait()
		if v, ok := p.Current(); v != nil || !ok {
			t.Errorf("a nil reading is a reading: %v, %t", v, ok)
		}
	})
}
