package limitful_test

import (
	"context"
	"runtime"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// countSamples is a policy with a sampler that runs every second.
func countSamples(samples *atomic.Int64) limitful.GroupConfig {
	return slotsFor(2, limitful.WithSampleInterval(time.Second),
		limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { samples.Add(1); return 2, nil }))
}

// DGC-009, DGC-013: a sampled group goes at the end of its idle time although no
// job comes, so that keys nobody uses cost no samples. A group without a sampler
// stays until the controller is used.
func TestIdleGroupStopsSampling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		var samples atomic.Int64
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id == "plain" {
				return slotsFor(1)
			}
			return countSamples(&samples)
		}, time.Minute, 10, limitful.WithObserver(seen.observe))
		if err != nil {
			t.Fatal(err)
		}
		wantNil(t, c.For("plain").Do(t.Context(), nothing))
		for _, key := range []string{"a", "b", "c"} {
			wantNil(t, c.For(key).Do(t.Context(), nothing))
		}
		elapse(time.Minute - 1)
		if s := c.Snapshot(); s.ActiveGroups != 4 || samples.Load() != 3*60 {
			t.Errorf("before the end of the idle time: %d samples, %+v", samples.Load(), s)
		}
		elapse(time.Hour)
		if s := c.Snapshot(); s.ActiveGroups != 1 || s.EvictedGroups != 3 || samples.Load() != 3*60 {
			t.Errorf("after it: %d samples, %+v", samples.Load(), s)
		}
		c.Close(limitful.Drain)
		evicted := seen.of(limitful.GroupEvicted)
		names := make([]string, 0, len(evicted))
		for _, e := range evicted {
			names = append(names, e.Group)
		}
		if slices.Sort(names); !slices.Equal(names, []string{"a", "b", "c"}) {
			t.Errorf("evictions announced for %v", names)
		}
	})
}

// DGC-010, DGC-011: a group with work is sampled on, whatever its idle time, and
// that time starts anew when the work is done.
func TestBusyGroupIsSampledOn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var samples atomic.Int64
		c := newTenants(t, countSamples(&samples), time.Minute, 1)
		running := hold(t.Context(), c.For("a"))
		elapse(time.Hour)
		if n := samples.Load(); n < 3600 {
			t.Errorf("%d samples in an hour of work", n)
		}
		running.finish(nil)
		wantNil(t, <-running.outcome)
		before := samples.Load()
		elapse(time.Hour)
		if n := samples.Load() - before; n < 58 || n > 60 || c.Snapshot().ActiveGroups != 0 {
			t.Errorf("%d samples in the idle minute after the work", n)
		}
		c.Close(limitful.Drain)
	})
}

// A full table of groups in use has room for a new key as soon as one of them,
// wherever it is in the order, has been idle for long enough.
//
// DGC-014: until then the key is refused.
// DGC-016: and then it is not.
func TestIdleGroupIsFoundAmongBusyOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const busy, quiet = 100, 100
		c := newTenants(t, slotsFor(1), time.Minute, busy+quiet+1)
		var running []*heldJob
		for key := range busy {
			running = append(running, hold(t.Context(), c.For("busy "+strconv.Itoa(key))))
		}
		for key := range quiet {
			wantNil(t, c.For("quiet "+strconv.Itoa(key)).Do(t.Context(), nothing))
		}
		elapse(time.Second)
		wantNil(t, c.For("idle").Do(t.Context(), nothing))
		elapse(time.Second)
		for key := range quiet { // all of them younger than "idle" now
			wantNil(t, c.For("quiet "+strconv.Itoa(key)).Do(t.Context(), nothing))
		}
		elapse(time.Minute - time.Second - 1)
		wantRefusal(t, c.For("new").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(1)
		wantNil(t, c.For("new").Do(t.Context(), nothing))
		wantRefusal(t, c.For("newer").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		if s := c.Snapshot(); s.EvictedGroups != 1 || s.InFlight != busy {
			t.Errorf("unexpected state %+v", s)
		}
		for _, job := range running {
			job.finish(nil)
		}
		c.Close(limitful.Drain)
	})
}

// A job that its group refuses counts as use, like one that runs.
func TestRefusedJobKeepsItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, slotsFor(1), time.Minute, 1)
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Minute - 1)
		err := c.For("a").DoWith(t.Context(), limitful.JobOptions{Cost: new(1)}, mustNotRun(t))
		wantRefusal(t, err, limitful.ErrInvalidJobOptions, "")
		elapse(time.Minute - 1)
		wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(1)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
	})
}

// DGC-021: an eviction is announced before the group it made room for, so that
// the events never show more groups than there may be.
func TestEvictionIsAnnouncedFirst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var order []string
		c := newTenants(t, slotsFor(1), time.Minute, 1, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.GroupCreated || e.Kind == limitful.GroupEvicted {
				order = append(order, e.Kind.String()+" "+e.Group)
			}
		}))
		for _, key := range []string{"a", "b"} {
			wantNil(t, c.For(key).Do(t.Context(), nothing))
			elapse(time.Minute)
		}
		c.Close(limitful.Drain)
		if want := []string{"group-created a", "group-evicted a", "group-created b"}; !slices.Equal(order, want) {
			t.Errorf("announced %v, want %v", order, want)
		}
	})
}

// A policy function that leaves through runtime.Goexit fails the jobs of its key
// and nothing else, also when its group took the place of another one.
func TestPolicyThatLeavesStrandsNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id == "bad" {
				<-gate
				runtime.Goexit()
			}
			return slotsFor(1)
		}, time.Minute, 1)
		if err != nil {
			t.Fatal(err)
		}
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Minute)
		submit(t.Context(), c.For("bad"), mustNotRun(t)) // its goroutine ends
		synctest.Wait()
		second := submit(t.Context(), c.For("bad"), mustNotRun(t))
		synctest.Wait()
		close(gate)
		wantRefusal(t, <-second, limitful.ErrGroupResolutionFailed, "")
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
	})
}

// An observer that leaves through runtime.Goexit takes only its own goroutine
// with it: the other jobs of the new key get their group, and Close returns.
func TestObserverOfAnEvictionStrandsNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		c := newTenants(t, slotsFor(1), time.Minute, 1, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.GroupEvicted && e.Group == "a" {
				<-gate
				runtime.Goexit()
			}
		}))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Minute)
		submit(t.Context(), c.For("b"), mustNotRun(t)) // its goroutine ends
		synctest.Wait()
		second := submit(t.Context(), c.For("b"), nothing)
		synctest.Wait()
		close(gate)
		wantNil(t, <-second)
		elapse(time.Minute)
		wantNil(t, c.For("c").Do(t.Context(), nothing)) // nothing holds b any more
		c.Close(limitful.Drain)
	})
}

// The same on the goroutine of a sampler's timer.
func TestObserverOfAnIdleSampledGroupStrandsNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var samples atomic.Int64
		c := newTenants(t, countSamples(&samples), time.Minute, 2, limitful.WithObserver(leaveOnce(limitful.GroupEvicted)))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		elapse(time.Hour)
		if n := c.Snapshot().ActiveGroups; n != 0 {
			t.Errorf("%d groups left", n)
		}
		c.Close(limitful.Drain)
	})
}

// Close waits for an eviction that a sampler's timer announces, so an observer
// hears nothing after Close.
func TestCloseWaitsForTheEvictionOfASampledGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		slow := make(chan struct{})
		var samples atomic.Int64
		c := newTenants(t, countSamples(&samples), time.Minute, 1, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.GroupEvicted {
				<-slow
			}
		}))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Hour)
		go c.Close(limitful.Drain)
		synctest.Wait()
		select {
		case <-c.Done():
			t.Error("closed while an observer still hears about an eviction")
		default:
		}
		close(slow)
		<-c.Done()
	})
}
