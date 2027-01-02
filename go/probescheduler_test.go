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
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

func mustFactory(t *testing.T, options ...limitful.ProbeFactoryOption) *limitful.ProbeFactory {
	t.Helper()
	f, err := limitful.NewProbeFactory(options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.Close)
	return f
}

// probeStartLog records which probe began a refresh and when, and the number of
// refreshes that ran at once.
type probeStartLog struct {
	origin time.Time

	mu            sync.Mutex
	starts        []string
	running, peak int
}

// read returns a measurement that takes d.
func (l *probeStartLog) read(name string, d time.Duration) func(context.Context) (string, error) {
	return func(context.Context) (string, error) {
		l.mu.Lock()
		l.starts = append(l.starts, name+"@"+time.Since(l.origin).String())
		l.running++
		l.peak = max(l.peak, l.running)
		l.mu.Unlock()
		if d > 0 {
			time.Sleep(d)
		}
		l.mu.Lock()
		l.running--
		l.mu.Unlock()
		return name, nil
	}
}

// sortStarts is for refreshes that start at the same instant, on goroutines
// that run in any order.
func (l *probeStartLog) sortStarts() {
	l.mu.Lock()
	defer l.mu.Unlock()
	slices.Sort(l.starts)
}

func (l *probeStartLog) check(t *testing.T, peak int, want ...string) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if !slices.Equal(l.starts, want) || l.peak != peak {
		t.Errorf("starts %v, peak %d\nwant   %v, peak %d", l.starts, l.peak, want, peak)
	}
	l.starts, l.peak = nil, l.running
}

// PB-015: the probes of a factory share one timer, and each keeps its own
// value, failure and freshness.
func TestFactoryProbesShareOneTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		f := mustFactory(t, limitful.WithClock(clock))
		shared := limitful.WithScheduler(f.Scheduler())
		number := mustProbe(t, readings(7), time.Minute, shared, limitful.WithFreshFor(time.Second))
		text := mustProbe(t, func(context.Context) (string, error) { return "up", nil }, time.Hour, shared)
		broken := mustProbe(t, readings(errProbeSource), 2*time.Hour, shared)
		synctest.Wait()
		if n := clock.Pending(); n != 1 {
			t.Errorf("%d timers for three probes", n)
		}
		clock.Advance(time.Second) // the probes read the factory's clock
		if s := number.Snapshot(); s.Value != 7 || s.IsFresh || s.LastFailure != nil {
			t.Errorf("number: %+v", s)
		}
		if s := text.Snapshot(); s.Value != "up" || !s.IsFresh || s.LastFailure != nil {
			t.Errorf("text: %+v", s)
		}
		if s := broken.Snapshot(); s.HasValue || !errors.Is(s.LastFailure, errProbeSource) {
			t.Errorf("broken: %+v", s)
		}
		clock.Advance(59 * time.Second)
		synctest.Wait()
		if a, b := number.Snapshot().Generation, text.Snapshot().Generation; a != 2 || b != 1 {
			t.Errorf("generations %d and %d", a, b)
		}
	})
}

// PB-016: refreshes follow the earliest due instant of unrelated intervals,
// also when probes come and go. Each interval starts when a refresh ends.
func TestFactorySchedulesByEarliestDue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t)
		shared := limitful.WithScheduler(f.Scheduler())
		a := mustProbe(t, log.read("a", 0), 7*time.Second, shared)
		synctest.Wait()
		log.check(t, 1, "a@0s")
		time.Sleep(time.Second)
		mustProbe(t, log.read("b", 500*time.Millisecond), 3*time.Second, shared) // sooner than a
		time.Sleep(7 * time.Second)                                              // 8 s
		synctest.Wait()
		log.check(t, 1, "b@1s", "b@4.5s", "a@7s", "b@8s")
		a.Close()
		mustProbe(t, log.read("c", 0), 1100*time.Millisecond, shared)
		time.Sleep(3 * time.Second) // 11 s
		log.check(t, 2, "c@8s", "c@9.1s", "c@10.2s")
		time.Sleep(time.Second) // 12 s, a was due at 14 s
		log.check(t, 1, "c@11.3s", "b@11.5s")
	})
}

// PB-017: without a cap every due probe starts at once, and none overlaps
// itself.
func TestFactoryIsUnlimitedByDefault(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t)
		shared := limitful.WithScheduler(f.Scheduler())
		for range 20 {
			mustProbe(t, log.read("p", 2500*time.Millisecond), time.Second, shared)
		}
		synctest.Wait()
		log.check(t, 20, slices.Repeat([]string{"p@0s"}, 20)...)
		time.Sleep(3400 * time.Millisecond)
		log.check(t, 20)
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		log.check(t, 20, slices.Repeat([]string{"p@3.5s"}, 20)...)
	})
}

// PB-018: with a cap, due probes wait in the order they fell due, and the
// intervals that pass meanwhile lead to one refresh.
func TestFactoryCapsConcurrentRefreshes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t, limitful.WithMaxConcurrentRefreshes(2))
		shared := limitful.WithScheduler(f.Scheduler())
		mustProbe(t, log.read("slow", 10*time.Second), time.Hour, shared)
		mustProbe(t, log.read("long", 10*time.Second), time.Hour, shared)
		mustProbe(t, log.read("x", 0), time.Second, shared)
		mustProbe(t, log.read("y", 0), time.Minute, shared)
		time.Sleep(9 * time.Second)
		log.sortStarts()
		log.check(t, 2, "long@0s", "slow@0s")
		time.Sleep(1500 * time.Millisecond) // ten intervals of x after it fell due
		log.sortStarts()
		log.check(t, 2, "x@10s", "y@10s")
		time.Sleep(time.Second)
		log.check(t, 1, "x@11s")
	})
}

// The refresh that fell due first starts first, and a fast probe cannot starve
// the others.
func TestFactoryCapIsFair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t, limitful.WithMaxConcurrentRefreshes(1))
		shared := limitful.WithScheduler(f.Scheduler())
		mustProbe(t, log.read("a", time.Second), time.Nanosecond, shared, limitful.WithRefreshTimeout(time.Hour))
		mustProbe(t, log.read("b", time.Second), time.Nanosecond, shared, limitful.WithRefreshTimeout(time.Hour))
		mustProbe(t, log.read("c", time.Second), time.Nanosecond, shared, limitful.WithRefreshTimeout(time.Hour))
		time.Sleep(5500 * time.Millisecond)
		log.check(t, 1, "a@0s", "b@1s", "c@2s", "a@3s", "b@4s", "c@5s")
	})
}

// Closing a probe frees its place, whether it waits for one or holds it.
func TestClosingAProbeKeepsTheSchedulerGoing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t, limitful.WithMaxConcurrentRefreshes(1))
		shared := limitful.WithScheduler(f.Scheduler())
		holder := mustProbe(t, func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() }, time.Hour, shared)
		waiting := mustProbe(t, log.read("waiting", 0), time.Hour, shared)
		mustProbe(t, log.read("last", 0), time.Hour, shared)
		synctest.Wait()
		waiting.Close()
		if waiting.Snapshot().HasValue {
			t.Error("a closed probe refreshed")
		}
		log.check(t, 0)
		holder.Close()
		synctest.Wait()
		log.check(t, 1, "last@0s")
	})
}

// Closing a factory cancels every running refresh at once, closes its probes
// for good and refuses new ones. The probes keep their last value.
func TestFactoryCloseEndsItsProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		f := mustFactory(t, limitful.WithClock(clock))
		shared := limitful.WithScheduler(f.Scheduler())
		stuck := func(ctx context.Context) (int, error) {
			<-ctx.Done()
			if context.Cause(ctx) != limitful.ErrClosed {
				t.Errorf("cause %v", context.Cause(ctx))
			}
			time.Sleep(time.Second)
			return 0, ctx.Err()
		}
		idle := mustProbe(t, readings(1), time.Hour, shared)
		first := mustProbe(t, stuck, time.Hour, shared)
		second := mustProbe(t, stuck, time.Hour, shared)
		sub := idle.Subscribe(4)
		synctest.Wait()

		start := time.Now()
		go first.Close() // closing a probe beside its factory is safe
		go f.Close()
		synctest.Wait()
		if !probeSignalOpen(f.Done()) || probeSignalOpen(idle.Done()) {
			t.Error("the factory is done too early, or an idle probe too late")
		}
		f.Close()
		if d := time.Since(start); d != time.Second || probeSignalOpen(f.Done()) {
			t.Errorf("closed after %v", d)
		}
		if probeSignalOpen(first.Done()) || probeSignalOpen(second.Done()) {
			t.Error("a probe outlived its factory")
		}
		for range sub.Events { // ends only because the factory closed the probe
		}
		if v, ok := idle.Current(); v != 1 || !ok || clock.Pending() != 0 {
			t.Errorf("current = %d, %t; %d timers left", v, ok, clock.Pending())
		}
		idle.Close()
		f.Close()

		p, err := limitful.NewProbe(readings(1), time.Hour, shared)
		if p != nil || !errors.Is(err, limitful.ErrClosed) || errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("new probe on a closed factory: %v, %v", p, err)
		}
	})
}

// A probe that waits for a place never starts once its factory closes.
func TestFactoryCloseStartsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		log := &probeStartLog{origin: time.Now()}
		f := mustFactory(t, limitful.WithMaxConcurrentRefreshes(1))
		shared := limitful.WithScheduler(f.Scheduler())
		mustProbe(t, log.read("holder", time.Second), time.Hour, shared)
		for range 20 {
			mustProbe(t, log.read("waiting", 0), time.Hour, shared)
		}
		synctest.Wait()
		f.Close()
		log.check(t, 1, "holder@0s")
	})
}

func TestFactoryWithoutProbesCloses(t *testing.T) {
	f := mustFactory(t)
	if !probeSignalOpen(f.Done()) {
		t.Error("done before Close")
	}
	f.Close()
	<-f.Done()
}

func TestFactoryRejectsInvalidConfig(t *testing.T) {
	f, err := limitful.NewProbeFactory(limitful.WithMaxConcurrentRefreshes(0))
	if f != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), "WithMaxConcurrentRefreshes") {
		t.Errorf("got %v, %v", f, err)
	}
	// The factory owns the time of its probes: a second clock is refused.
	shared := limitful.WithScheduler(mustFactory(t).Scheduler())
	clock := limitful.WithClock(limitfultest.NewManualClock(time.Unix(0, 0)))
	p, err := limitful.NewProbe(readings(1), time.Second, shared, clock)
	if p != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), "WithClock: ") {
		t.Errorf("got %v, %v", p, err)
	}
}
