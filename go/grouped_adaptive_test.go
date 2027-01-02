package limitful_test

import (
	"context"
	"errors"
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

// backOff goes to the lowest limit when the dependency refuses a job, and back
// to the normal one afterwards.
var backOff = limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
	if o.Throttled > 0 {
		return limitful.CapacityProposal{Target: o.Minimum, Reason: "pressure"}
	}
	return limitful.CapacityProposal{Target: o.Nominal, Reason: "normal"}
})

func refused(context.Context) error { return errRefused }

// moves returns the accepted moves of each group's limit.
func moves(events []limitful.Event) map[string][]string {
	found := make(map[string][]string)
	for _, e := range events {
		found[e.Group] = append(found[e.Group], e.Reason)
	}
	return found
}

// AC-002, AC-018: a static group adapts on its own. What its jobs report lowers
// its limit and no other one, and its events name it.
func TestGroupsAdaptOnTheirOwn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c := newGrouped(t, []limitful.Group[string]{
			limitful.NewGroup("card", 4, input("card"), limitful.WithAdaptive(backOff), limitful.WithClassify(refusedIsThrottled)),
			limitful.NewGroup("bank", 4, input("bank"), limitful.WithAdaptive(backOff), limitful.WithClassify(refusedIsThrottled)),
			limitful.NewGroup("cash", 4, input("cash")),
		}, limitful.WithObserver(seen.observe))
		for _, lane := range []string{"card", "bank", "cash"} {
			_ = c.For(lane).Do(t.Context(), map[string]func(context.Context) error{
				"card": refused, "bank": nothing, "cash": refused,
			}[lane])
		}
		passEvaluations(evaluation)
		got := c.Snapshot().Groups
		if got["card"].Allocation != 1 || got["bank"].Allocation != 4 || got["cash"].Allocation != 4 {
			t.Errorf("unexpected limits %+v", got)
		}
		var now meter
		for range 3 {
			submit(t.Context(), c.For("card"), func(context.Context) error { now.during(func() { time.Sleep(time.Second / 4) }); return nil })
		}
		synctest.Wait()
		if s := c.Snapshot().Groups["card"]; s.InFlight != 1 || s.Queued != 2 {
			t.Errorf("a group at a limit of 1 runs %+v", s)
		}
		passEvaluations(sustained + evaluation)
		if got := c.Snapshot().Groups["card"].Allocation; got != 4 {
			t.Errorf("the limit did not return: %d", got)
		}
		c.Close(limitful.Drain)
		want := []string{"pressure", "normal"}
		if got := moves(seen.of(limitful.CapacityChanged)); len(got) != 1 || !slices.Equal(got["card"], want) {
			t.Errorf("got moves %v, want %v of card", got, want)
		}
		for _, e := range seen.of(limitful.CapacityRejected) {
			if e.Group != "card" {
				t.Errorf("unexpected event %+v", e)
			}
		}
	})
}

// AC-012, AC-026: the number given to a group is its ceiling, and the global
// concurrency stays one for all groups together, however much each overclocks.
func TestAdaptedGroupsKeepTheirCeilings(t *testing.T) {
	overclock := limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1))
	for name, lanes := range map[string]func(t *testing.T, seen *recorder) (gate func(string) limitful.Controller, closed func(limitful.ShutdownMode)){
		"static": func(t *testing.T, seen *recorder) (func(string) limitful.Controller, func(limitful.ShutdownMode)) {
			c := newGrouped(t, []limitful.Group[string]{
				limitful.NewGroup("a", 3, input("a"), overclock), limitful.NewGroup("b", 3, input("b"), overclock),
			}, limitful.WithGlobalConcurrency(4), limitful.WithObserver(seen.observe))
			return func(lane string) limitful.Controller { return c.For(lane) }, c.Close
		},
		"dynamic": func(t *testing.T, seen *recorder) (func(string) limitful.Controller, func(limitful.ShutdownMode)) {
			c := newTenants(t, slotsFor(3, overclock), time.Minute, 2, limitful.WithGlobalConcurrency(4), limitful.WithObserver(seen.observe))
			return func(lane string) limitful.Controller { return c.For(lane) }, c.Close
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				seen := &recorder{}
				gate, closed := lanes(t, seen)
				var all meter
				each := map[string]*meter{"a": {}, "b": {}}
				var stops []func()
				for lane, own := range each {
					stops = append(stops, saturate(t, gate(lane), 6, func(ctx context.Context) error {
						var err error
						all.during(func() { own.during(func() { err = takesTime(ctx) }) })
						return err
					}))
				}
				passEvaluations(sustained - evaluation/2)
				if _, peak, _ := all.read(); peak != 2 {
					t.Errorf("%d jobs at once before any overclock, want 2", peak)
				}
				passEvaluations(sustained)
				if _, peak, _ := all.read(); peak != 4 {
					t.Errorf("%d jobs at once in all groups, want the global 4", peak)
				}
				for lane, own := range each {
					if _, peak, _ := own.read(); peak < 2 || peak > 3 {
						t.Errorf("%s: %d jobs at once, want an overclock to at most 3", lane, peak)
					}
				}
				for _, stop := range stops {
					stop()
				}
				closed(limitful.Drain)
				for lane, reasons := range moves(seen.of(limitful.CapacityChanged)) {
					if each[lane] == nil || reasons[0] != "sustained-demand" {
						t.Errorf("unexpected moves of %q: %v", lane, reasons)
					}
				}
			})
		})
	}
}

// AC-002, AC-012, DGC-013: keys with a throughput policy adapt on their own too.
func TestThroughputGroupAdapts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, perSecond(4, limitful.WithAdaptive(backOff), limitful.WithClassify(refusedIsThrottled)), time.Hour, 2)
		_ = c.For("slow").Do(t.Context(), refused)
		wantNil(t, c.For("fast").Do(t.Context(), nothing))
		passEvaluations(evaluation)
		slow, fast := newStarts(), newStarts()
		for range 8 {
			submit(t.Context(), c.For("slow"), slow.job(1, nil))
			submit(t.Context(), c.For("fast"), fast.job(1, nil))
		}
		passEvaluations(3*time.Second - time.Millisecond)
		if got := slow.within(0, 3*time.Second); got != 3 {
			t.Errorf("%d starts in three seconds at a limit of 1", got)
		}
		if got := fast.within(0, 2*time.Second); got != 8 {
			t.Errorf("%d starts in two seconds at a limit of 4", got)
		}
		c.Close(limitful.CancelPending)
	})
}

// DGC-009, DGC-010: a group is not evicted while its policy is raising a limit
// that was lowered, because the key would return with the normal one at once.
func TestLoweredGroupIsKeptUntilItRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c := newTenants(t, slotsFor(4, limitful.WithAdaptive(backOff), limitful.WithClassify(refusedIsThrottled)),
			2*time.Second, 1, limitful.WithObserver(seen.observe))
		_ = c.For("a").Do(t.Context(), refused)
		passEvaluations(sustained)
		wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		passEvaluations(3*evaluation + evaluation/2)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		if got, want := moves(seen.of(limitful.CapacityChanged))["a"], []string{"pressure", "normal"}; !slices.Equal(got, want) {
			t.Errorf("got moves %v, want %v", got, want)
		}
		c.Close(limitful.Drain)
	})
}

// DGC-009: but a limit that its policy leaves low keeps no group, and it does not
// make the credits of a bucket count for longer than at the normal limit.
func TestGroupLeftAtALowLimitIsEvicted(t *testing.T) {
	stayLow := limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
		return limitful.CapacityProposal{Target: 1}
	})
	bucket := limitful.ThroughputGroup(60, time.Minute, limitful.TokenBucket(5), limitful.MaxQueued(1), limitful.WithAdaptive(stayLow))
	for name, group := range map[string]limitful.GroupConfig{"slots": slotsFor(4, limitful.WithAdaptive(stayLow)), "bucket": bucket} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTenants(t, group, 2*time.Second, 1)
				wantNil(t, c.For("a").Do(t.Context(), nothing))
				passEvaluations(5 * evaluation)
				wantNil(t, c.For("b").Do(t.Context(), nothing))
				c.Close(limitful.Drain)
			})
		})
	}
}

// DGC-009, DGC-014: a policy that never settles, or never returns, does not keep
// its key for ever, also if the controller is not used any more.
func TestUnsettledPolicyDoesNotKeepItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		var calls atomic.Int64
		restless := limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
			if calls.Add(1)%11 == 1 { // lowers the limit as soon as it has been raised
				return limitful.CapacityProposal{Target: 2}
			}
			return limitful.CapacityProposal{Target: 4}
		})
		c := newTenants(t, slotsFor(4, limitful.WithAdaptive(restless)), time.Minute, 1, limitful.WithClock(clock))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		clock.Advance(5 * time.Minute)
		if got := c.Snapshot().ActiveGroups; got != 1 {
			t.Errorf("%d groups within the time that a policy gets to settle", got)
		}
		clock.Advance(2 * time.Minute)
		if got := c.Snapshot(); got.ActiveGroups != 0 || clock.Pending() != 0 {
			t.Errorf("%d timers are left: %+v", clock.Pending(), got)
		}
		c.Close(limitful.Drain)
	})
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		stuck := limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
			<-release
			panic("late")
		})
		seen := &recorder{}
		c := newTenants(t, slotsFor(4, limitful.WithAdaptive(stuck)), time.Minute, 1, limitful.WithObserver(seen.observe))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(2 * time.Minute)
		wantRefusal(t, c.For("b").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(5 * time.Minute)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		go c.Close(limitful.Drain)
		synctest.Wait()
		select {
		case <-c.Done():
			t.Error("the shutdown did not wait for the policy of a group that is gone")
		default:
		}
		close(release)
		<-c.Done()
		if got := groupsOf(seen.of(limitful.Failed)); !strings.Contains(got, "a") {
			t.Errorf("the failure of the late policy was lost: %q", got)
		}
	})
}

// AC-025, DGC-024: a shutdown ends the overclock of every group before the drain
// goes on and leaves no timer, even if an observer leaves through
// runtime.Goexit meanwhile.
func TestCloseEndsTheAdaptationOfAllGroups(t *testing.T) {
	for name, leaves := range map[string]bool{"quiet observer": false, "observer that leaves": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clock := limitfultest.NewManualClock(time.Unix(0, 0))
				var mu sync.Mutex
				ended := map[string]int{}
				c := newTenants(t, slotsFor(2, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1))), time.Hour, 3,
					limitful.WithClock(clock), limitful.WithObserver(func(e limitful.Event) {
						if e.Kind == limitful.CapacityChanged && e.Reason == "shutdown" {
							mu.Lock()
							ended[e.Group]++
							mu.Unlock()
							if leaves {
								runtime.Goexit()
							}
						}
					}))
				release := make(chan struct{})
				var outcomes []<-chan error
				for _, key := range []string{"a", "b", "c"} {
					wantNil(t, c.For(key).Do(t.Context(), nothing))
					for range 4 {
						outcomes = append(outcomes, submit(t.Context(), c.For(key), func(context.Context) error { <-release; return nil }))
					}
				}
				synctest.Wait()
				clock.Advance(sustained)
				synctest.Wait()
				if got := c.Snapshot().InFlight; got != 6 {
					t.Fatalf("%d jobs run, want two of each key", got)
				}
				go c.Close(limitful.Drain)
				synctest.Wait()
				mu.Lock()
				if len(ended) != 3 || ended["a"] != 1 || ended["b"] != 1 || ended["c"] != 1 {
					t.Errorf("overclocks ended by the shutdown: %v", ended)
				}
				mu.Unlock()
				close(release)
				<-c.Done()
				for _, outcome := range outcomes {
					wantNil(t, <-outcome)
				}
				if got := clock.Pending(); got != 0 {
					t.Errorf("%d timers are left", got)
				}
			})
		})
	}
}

// A shutdown that waits for the policy of one group stops the others meanwhile.
func TestBlockedPolicyLeavesNoOtherGroupAtWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		stuck := limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
			<-release
			return limitful.CapacityProposal{Target: o.Nominal}
		})
		var asked atomic.Int64
		count := limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
			asked.Add(1)
			return limitful.CapacityProposal{Target: o.Nominal}
		})
		c := newGrouped(t, []limitful.Group[string]{
			limitful.NewGroup("stuck", 1, input("stuck"), limitful.WithAdaptive(stuck)),
			limitful.NewGroup("other", 1, input("other"), limitful.WithAdaptive(count)),
		})
		wantNil(t, c.For("stuck").Do(t.Context(), nothing))
		other := hold(t.Context(), c.For("other"))
		passEvaluations(evaluation)
		go c.Close(limitful.Drain)
		synctest.Wait()
		before := asked.Load()
		passEvaluations(10 * evaluation)
		if got := asked.Load(); before == 0 || got != before {
			t.Errorf("the policy of the other group was asked %d times, then %d", before, got)
		}
		other.finish(nil)
		close(release)
		<-c.Done()
	})
}

// A policy is checked once, before any job: its mistakes are refused and its
// warnings name the group.
func TestAdaptedGroupConfiguration(t *testing.T) {
	static := func(options ...limitful.GroupOption) error {
		_, err := limitful.NewGroupedRateController([]limitful.Group[string]{limitful.NewGroup("a", 2, input("a"), options...)})
		return err
	}
	dynamic := func(group limitful.GroupConfig) error {
		_, err := limitful.NewDynamicGroupController(sameKey, group, time.Minute, 1)
		return err
	}
	overclock := func(nominal int) limitful.AdaptiveOption {
		return limitful.WithAdaptive(limitful.DefaultOverclockPolicy(nominal))
	}
	classify := limitful.WithClassify(refusedIsThrottled)
	safety := limitful.WithSafety(func() (bool, bool) { return true, true })
	for name, err := range map[string]error{
		"static nominal":     static(overclock(0)),
		"static classifier":  static(classify),
		"static safety":      static(safety),
		"slots nominal":      dynamic(slotsFor(2, overclock(0))),
		"slots classifier":   dynamic(slotsFor(2, classify)),
		"credits nominal":    dynamic(perSecond(2, overclock(0))),
		"credits safety":     dynamic(perSecond(2, safety)),
		"policy of no slots": dynamic(slotsFor(0, overclock(1))),
	} {
		if !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	for name, err := range map[string]error{
		"static": static(overclock(1), classify, safety), "slots": dynamic(slotsFor(2, overclock(1), classify, safety)),
		"credits": dynamic(perSecond(2, overclock(1), classify, safety)),
	} {
		if err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, warnings := range map[string][]limitful.ConfigWarning{
		`group "a"`:   newGrouped(t, []limitful.Group[string]{limitful.NewGroup("a", 2, input("a"), overclock(3))}).Warnings(),
		"every group": newTenants(t, slotsFor(2, overclock(3)), time.Minute, 1).Warnings(),
	} {
		if len(warnings) != 1 || warnings[0].Setting != "DefaultOverclockPolicy" || !strings.HasPrefix(warnings[0].Message, name) {
			t.Errorf("%s: got %v", name, warnings)
		}
	}
}

// A group without a policy arms no timer and starts no evaluation.
func TestGroupsWithoutAPolicyArmNoTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		static := newGrouped(t, []limitful.Group[string]{limitful.NewGroup("a", 1, input("a"))}, limitful.WithClock(clock))
		dynamic := newTenants(t, slotsFor(1), time.Second, 1, limitful.WithClock(clock))
		wantNil(t, static.For("a").Do(t.Context(), nothing))
		wantNil(t, dynamic.For("a").Do(t.Context(), nothing))
		if got := clock.Pending(); got != 0 {
			t.Errorf("%d timers are armed", got)
		}
		static.Close(limitful.Drain)
		dynamic.Close(limitful.Drain)
	})
}
