package limitful_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// perSecond is the policy of n credits per second.
func perSecond(n int, options ...limitful.ThroughputOption) limitful.GroupConfig {
	return limitful.ThroughputGroup(n, time.Second, limitful.SlidingWindow(), limitful.MaxQueued(20), options...)
}

// DGC-025, DGC-031: a period makes a throughput group, whose limit is a number
// of credits. Each key has its own.
// DGC-020: the snapshot counts both kinds of group.
// DGC-019: and says that nothing bounds the running jobs.
func TestThroughputGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id == "slots" {
				return slotsFor(3)
			}
			return perSecond(2)
		}, time.Minute, 10, limitful.WithObserver(seen.observe))
		if err != nil {
			t.Fatal(err)
		}
		begin := time.Now()
		starts := map[string]chan time.Duration{"a": make(chan time.Duration, 10), "b": make(chan time.Duration, 10)}
		for range 3 {
			for key, started := range starts {
				submit(t.Context(), c.For(key), func(context.Context) error { started <- time.Since(begin); return nil })
			}
		}
		elapse(time.Hour)
		for key, started := range starts {
			if a, b, late := <-started, <-started, <-started; a != 0 || b != 0 || late != time.Second {
				t.Errorf("%s: started at %v, %v and %v", key, a, b, late)
			}
		}
		cost := limitful.JobOptions{Cost: new(3)}
		wantRefusal(t, c.For("a").DoWith(t.Context(), cost, mustNotRun(t)), limitful.ErrInvalidJobOptions, "")
		wantNil(t, c.For("a").DoWith(t.Context(), limitful.JobOptions{Cost: new(2)}, nothing))
		wantNil(t, c.For("slots").Do(t.Context(), nothing))
		s := c.Snapshot()
		if s.ThroughputGroups != 1 || s.ConcurrencyGroups != 1 || s.Bound != limitful.Unbounded || s.MaxInFlight != 0 {
			t.Errorf("unexpected snapshot %+v", s)
		}
		c.Close(limitful.Drain)
		if created := seen.of(limitful.GroupCreated); created[0].Reason != "throughput" {
			t.Errorf("unexpected creation %+v", created[0])
		}
		if spent := seen.of(limitful.CreditsSpent); len(spent) != 7 || spent[0].Group == "" {
			t.Errorf("%d events about credits, first %+v", len(spent), spent)
		}
	})
}

// DGC-018: the global ceiling bounds throughput groups too, and a job that the
// rate has held back gets its place by age, with no one to wake it but the
// clock or the end of a job in another group.
func TestThroughputGroupUnderTheCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id == "rated" {
				return perSecond(1)
			}
			return slotsFor(5)
		}, time.Minute, 10, limitful.WithGlobalConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		started := make(startLog, 10)
		wantNil(t, c.For("rated").Do(t.Context(), nothing))
		submit(t.Context(), c.For("rated"), started.job("rated"))
		synctest.Wait()
		busy := hold(t.Context(), c.For("busy"))
		submit(t.Context(), c.For("busy"), started.job("busy"))
		elapse(time.Hour) // the rate lets the first one go, the ceiling does not
		started.want(t)
		busy.finish(nil)
		synctest.Wait()
		started.want(t, "rated", "busy")

		submit(t.Context(), c.For("rated"), started.job("by the clock"))
		synctest.Wait()
		started.want(t)
		elapse(time.Second)
		synctest.Wait()
		started.want(t, "by the clock")
		c.Close(limitful.Drain)
	})
}

// A key does not get a new allowance by being forgotten: its group stays until
// its past starts no longer count.
func TestSpentGroupIsKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hourly := limitful.ThroughputGroup(1, time.Hour, limitful.SlidingWindow(), limitful.MaxQueued(1))
		c := newTenants(t, hourly, time.Minute, 1)
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Hour - 1)
		wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(1)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
	})
}

// DGC-016: groups that must stay because of their past starts do not hide one
// that can go, however many they are.
func TestIdleGroupIsFoundAmongSpentOnes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const spent = 50
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id[0] == '#' {
				return limitful.ThroughputGroup(1, time.Hour, limitful.SlidingWindow(), limitful.MaxQueued(1))
			}
			return slotsFor(1)
		}, time.Minute, spent+1)
		if err != nil {
			t.Fatal(err)
		}
		for key := range spent {
			gate := c.For("#" + strconv.Itoa(key))
			wantNil(t, gate.Do(t.Context(), nothing))
			// A refused job is use, which must not bring the end of the stay forward.
			err := gate.DoWith(t.Context(), limitful.JobOptions{Cost: new(2)}, mustNotRun(t))
			wantRefusal(t, err, limitful.ErrInvalidJobOptions, "")
		}
		elapse(time.Second)
		wantNil(t, c.For("idle").Do(t.Context(), nothing))
		elapse(time.Minute)
		wantNil(t, c.For("new").Do(t.Context(), nothing))
		if s := c.Snapshot(); s.ThroughputGroups != spent || s.EvictedGroups != 1 {
			t.Errorf("unexpected state %+v", s)
		}
		c.Close(limitful.Drain)
	})
}

// shifted is a clock that runs as fast as the real one but shows another time.
type shifted struct{ by time.Duration }

func (c shifted) Now() time.Time { return time.Now().Add(c.by) }

func (shifted) AfterFunc(d time.Duration, fn func()) func() bool { return time.AfterFunc(d, fn).Stop }

// DGC-032: the same when the group has a clock of its own, which must not be
// mixed up with the owner's.
func TestSpentGroupWithItsOwnClockIsKept(t *testing.T) {
	for _, by := range []time.Duration{-1000 * time.Hour, 1000 * time.Hour} {
		t.Run(by.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				hourly := limitful.ThroughputGroup(1, time.Hour, limitful.SlidingWindow(), limitful.MaxQueued(1),
					limitful.WithClock(shifted{by}))
				c := newTenants(t, hourly, time.Minute, 1)
				begin := time.Now()
				wantNil(t, c.For("a").Do(t.Context(), nothing))
				elapse(time.Hour / 2)
				wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
				wantNil(t, c.For("a").Do(t.Context(), nothing))
				if waited := time.Since(begin); waited != time.Hour {
					t.Errorf("the second job started after %v", waited)
				}
				elapse(time.Hour - 1)
				wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
				elapse(1)
				wantNil(t, c.For("b").Do(t.Context(), nothing))
				c.Close(limitful.Drain)
			})
		})
	}
}

// DGC-010: a job that waits for the rate keeps its group.
func TestQueuedRatedJobKeepsItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hourly := limitful.ThroughputGroup(1, time.Hour, limitful.SlidingWindow(), limitful.MaxQueued(1))
		c := newTenants(t, hourly, time.Nanosecond, 1)
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		queued := submit(t.Context(), c.For("a"), nothing)
		elapse(time.Hour / 2)
		err := c.For("b").Do(t.Context(), mustNotRun(t))
		if !errors.Is(err, limitful.ErrGroupCapacityReached) {
			t.Errorf("got %v", err)
		}
		wantNil(t, <-queued)
		c.Close(limitful.Drain)
	})
}
