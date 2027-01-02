package limitful_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

type tenants = limitful.DynamicGroupController[string, string]

func sameKey(id string) string { return id }

// newTenants returns a controller with one policy for every tenant.
func newTenants(t testing.TB, group limitful.GroupConfig, timeToLive time.Duration, limit int, options ...limitful.DynamicOption) *tenants {
	t.Helper()
	c, err := limitful.NewDynamicGroupController(sameKey, group, timeToLive, limit, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// slotsFor is the policy of n slots and a queue of 10.
func slotsFor(n int, options ...limitful.RateOption) limitful.GroupConfig {
	return limitful.ConcurrencyGroup(n, limitful.MaxQueued(10), options...)
}

func groupsOf(events []limitful.Event) string {
	var names []string
	for _, e := range events {
		names = append(names, e.Group)
	}
	return strings.Join(names, " ")
}

// DGC-001: the first job of a key creates its group and runs.
// DGC-002: later jobs of the key use that group.
// DGC-005: the selector runs once for each job.
// DGC-021: the creation is announced once.
// DGC-030: the limit of a concurrency group is its number of slots.
func TestKeyGetsOneGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		var selected atomic.Int32
		c, err := limitful.NewDynamicGroupController(func(id int) string {
			selected.Add(1)
			return []string{"even", "odd"}[id%2]
		}, slotsFor(2), time.Minute, 10, limitful.WithObserver(seen.observe))
		if err != nil {
			t.Fatal(err)
		}
		release := make(chan struct{})
		var even meter
		for range 5 {
			submit(t.Context(), c.For(4), func(context.Context) error {
				even.during(func() { <-release })
				return nil
			})
		}
		synctest.Wait()
		if running, _, _ := even.read(); running != 2 {
			t.Errorf("%d running in a group of 2", running)
		}
		close(release)
		synctest.Wait()
		wantNil(t, c.For(7).Do(t.Context(), nothing))
		if n := selected.Load(); n != 6 {
			t.Errorf("selector ran %d times for 6 jobs", n)
		}
		c.Close(limitful.Drain)
		created := seen.of(limitful.GroupCreated)
		if groupsOf(created) != "even odd" || created[0].Reason != "concurrency" {
			t.Errorf("unexpected creations %+v", created)
		}
		for _, e := range seen.of(limitful.ItemComplete) {
			if e.Group != "even" && e.Group != "odd" {
				t.Errorf("outcome without its group: %+v", e)
			}
		}
	})
}

// DGC-003: concurrent first jobs of a key create one group and all use it.
// DGC-034: the policy is computed once for that group, and again when the key
// comes back after its group was evicted. Keys may have different policies.
func TestPolicyIsComputedOncePerGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		computed := map[string]int{}
		gate := make(chan struct{})
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			<-gate
			computed[id]++
			return slotsFor(len(id))
		}, time.Minute, 10)
		if err != nil {
			t.Fatal(err)
		}
		var three meter
		release := make(chan struct{})
		for range 8 {
			submit(t.Context(), c.For("abc"), func(context.Context) error {
				three.during(func() { <-release })
				return nil
			})
		}
		synctest.Wait()
		if s := c.Snapshot(); s.ActiveGroups != 1 || s.ConcurrencyGroups != 0 {
			t.Errorf("while the policy is computed: %+v", s)
		}
		close(gate)
		synctest.Wait()
		if running, _, _ := three.read(); running != 3 || computed["abc"] != 1 {
			t.Errorf("%d running, policy computed %d times", running, computed["abc"])
		}
		close(release)
		elapse(time.Hour)
		wantNil(t, c.For("z").Do(t.Context(), nothing))
		wantNil(t, c.For("abc").Do(t.Context(), nothing))
		if computed["abc"] != 2 || computed["z"] != 1 {
			t.Errorf("policies computed: %v", computed)
		}
		c.Close(limitful.Drain)
	})
}

// A caller that gives up does not wait for a policy that takes its time.
func TestCallerLeavesDuringCreation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(string) limitful.GroupConfig {
			<-gate
			return slotsFor(1)
		}, time.Minute, 10)
		if err != nil {
			t.Fatal(err)
		}
		first := submit(t.Context(), c.For("a"), nothing)
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		second := submit(ctx, c.For("a"), mustNotRun(t))
		synctest.Wait()
		cancel()
		wantRefusal(t, <-second, limitful.ErrCancelled, limitful.Queued)
		close(gate)
		wantNil(t, <-first)
		c.Close(limitful.Drain)
	})
}

// DGC-004: a saturated group delays no other one.
func TestGroupsAreIsolated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, slotsFor(1), time.Minute, 10)
		busy := hold(t.Context(), c.For("a"))
		queued := submit(t.Context(), c.For("a"), nothing)
		synctest.Wait()
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 1 {
			t.Errorf("unexpected state %+v", s.QueueSnapshot)
		}
		busy.finish(nil)
		wantNil(t, <-queued)
		c.Close(limitful.Drain)
	})
}

// DGC-006: a selector that panics fails its job before any queue.
// The same goes for a key that could not be found again.
func TestKeyThatCannotBeUsed(t *testing.T) {
	c, err := limitful.NewDynamicGroupController(func(key any) any {
		if key == "boom" {
			panic("boom")
		}
		return key
	}, slotsFor(1), time.Minute, 10)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(limitful.Drain)
	for name, key := range map[string]any{"panic": "boom", "not comparable": []int{1}, "not equal to itself": math.NaN()} {
		err := c.For(key).Do(t.Context(), mustNotRun(t))
		wantRefusal(t, err, limitful.ErrGroupResolutionFailed, "")
		if refusal := refusalOf(t, err); refusal.Cause == nil || refusal.JobID == "" {
			t.Errorf("%s: incomplete error %+v", name, refusal)
		}
	}
	if s := c.Snapshot(); s.ActiveGroups != 0 || s.PeakActiveGroups != 0 {
		t.Errorf("groups were created: %+v", s)
	}
	wantNil(t, c.For(nil).Do(t.Context(), nothing)) // nil is a key like any other
}

// DGC-035: a policy without a queue bound fails when its group is created.
// A failed creation leaves nothing behind, and the next job tries again.
func TestPolicyThatCannotBeUsed(t *testing.T) {
	var calls int
	c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
		calls++
		switch {
		case id == "panic":
			panic("boom")
		case id == "unbounded":
			return limitful.ConcurrencyGroup(1, limitful.QueueBound{})
		case id == "zero" || calls < 5:
			return limitful.GroupConfig{}
		}
		return slotsFor(1)
	}, time.Minute, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(limitful.Drain)
	for _, key := range []string{"panic", "unbounded", "zero", "late"} {
		err := c.For(key).Do(t.Context(), mustNotRun(t))
		wantRefusal(t, err, limitful.ErrGroupResolutionFailed, "")
		if key != "panic" && !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("%s: %v does not say that the policy is invalid", key, err)
		}
	}
	wantNil(t, c.For("late").Do(t.Context(), nothing))
}

// DGC-009: a group is evicted once it has been idle for its time to live.
// DGC-020: snapshots count groups, evictions and refusals.
// DGC-021: the eviction is announced once.
func TestIdleGroupIsEvicted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c := newTenants(t, slotsFor(1), time.Minute, 2, limitful.WithObserver(seen.observe))
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Minute - 1)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		if got := groupsOf(seen.of(limitful.GroupEvicted)); got != "" {
			t.Errorf("evicted too early: %v", got)
		}
		elapse(1)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		if got := groupsOf(seen.of(limitful.GroupEvicted)); got != "a" {
			t.Errorf("evicted %q, want a", got)
		}
		s := c.Snapshot()
		if s.ActiveGroups != 1 || s.ConcurrencyGroups != 1 || s.PeakActiveGroups != 2 || s.EvictedGroups != 1 || s.RefusedJobs != 0 {
			t.Errorf("unexpected snapshot %+v", s)
		}
		c.Close(limitful.Drain)
		if s := c.Snapshot(); s.ActiveGroups != 0 {
			t.Errorf("%d groups after Close", s.ActiveGroups)
		}
	})
}

// DGC-010: a group with queued work is never evicted, however long it waits.
// DGC-011: nor is one with running work, also after its caller has left.
// DGC-014: at the limit a new key is refused.
// DGC-015: that refusal differs from a full queue.
// DGC-016: an idle group makes room first.
func TestBusyGroupIsNeverEvicted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c := newTenants(t, slotsFor(1), time.Minute, 2, limitful.WithGlobalConcurrency(1), limitful.WithObserver(seen.observe))
		ctx, leave := context.WithCancel(t.Context())
		running := hold(ctx, c.For("running"))
		queued := submit(t.Context(), c.For("queued"), nothing)
		synctest.Wait()
		leave()
		wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
		for range 3 {
			elapse(time.Hour)
			err := c.For("new").Do(t.Context(), mustNotRun(t))
			wantRefusal(t, err, limitful.ErrGroupCapacityReached, "")
			if errors.Is(err, limitful.ErrQueueFull) {
				t.Error("the refusal looks like a full queue")
			}
		}
		if s := c.Snapshot(); s.ActiveGroups != 2 || s.RefusedJobs != 3 || s.EvictedGroups != 0 {
			t.Errorf("unexpected snapshot %+v", s)
		}
		if got := groupsOf(seen.of(limitful.GroupCapacityReached)); got != "new new new" {
			t.Errorf("refusals announced for %q", got)
		}
		running.finish(nil)
		wantNil(t, <-queued)

		// The time to live counts from the end of the last work.
		elapse(time.Minute - 1)
		wantRefusal(t, c.For("new").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(1)
		wantNil(t, c.For("new").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
	})
}

// The time to live also counts from a job that left the queue without running.
func TestCancelledJobKeepsItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, slotsFor(1), time.Minute, 2, limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("a"))
		ctx, cancel := context.WithCancel(t.Context())
		queued := submit(ctx, c.For("b"), mustNotRun(t))
		elapse(time.Hour)
		cancel()
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		elapse(time.Minute - 1)
		wantRefusal(t, c.For("c").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		running.finish(nil)
		c.Close(limitful.Drain)
	})
}

// DGC-009: sampling is no work. A group that is sampled more often than its time
// to live still goes when it has been idle that long.
func TestSamplingKeepsNoGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sampled := slotsFor(2, limitful.WithSampleInterval(time.Second),
			limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return 2, nil }))
		c := newTenants(t, sampled, time.Minute, 1)
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		elapse(time.Minute)
		wantNil(t, c.For("b").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
	})
}

// DGC-012: a job for a group that is due for eviction keeps it.
func TestLateJobRevivesItsGroup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		seen := &recorder{}
		c := newTenants(t, slotsFor(1), time.Minute, 1, limitful.WithObserver(seen.observe))
		for range 3 {
			wantNil(t, c.For("a").Do(t.Context(), nothing))
			elapse(time.Hour)
		}
		wantNil(t, c.For("a").Do(t.Context(), nothing))
		c.Close(limitful.Drain)
		if n := len(seen.of(limitful.GroupCreated)); n != 1 || len(seen.of(limitful.GroupEvicted)) != 0 {
			t.Errorf("created %d groups for one key in use", n)
		}
	})
}

// DGC-013: eviction ends everything the group had, here its sampling.
// DGC-024: nothing runs before the first job, and nothing runs for the groups
// themselves afterwards.
func TestEvictionLeavesNothingRunning(t *testing.T) {
	clock := limitfultest.NewManualClock(time.Unix(0, 0))
	var samples atomic.Int32
	sampled := slotsFor(2, limitful.WithSampleInterval(time.Hour),
		limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { samples.Add(1); return 2, nil }))
	c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
		if id == "sampled" {
			return sampled
		}
		return slotsFor(1)
	}, time.Minute, 10, limitful.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if n := clock.Pending(); n != 0 || samples.Load() != 0 {
		t.Errorf("%d timers and %d samples before the first job", n, samples.Load())
	}
	wantNil(t, c.For("sampled").Do(t.Context(), nothing))
	if n := clock.Pending(); n != 1 {
		t.Errorf("%d timers, want the sampler's", n)
	}
	clock.Advance(time.Minute)
	wantNil(t, c.For("plain").Do(t.Context(), nothing))
	if n := clock.Pending(); n != 0 || c.Snapshot().ActiveGroups != 1 {
		t.Errorf("%d timers left by an evicted group: %+v", n, c.Snapshot())
	}
	c.Close(limitful.Drain)
}

// DGC-017: the limit on groups holds under concurrent new keys.
func TestGroupLimitHoldsUnderPressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, slotsFor(1), time.Minute, 3)
		release := make(chan struct{})
		var refused atomic.Int32
		var callers sync.WaitGroup
		for i := range 50 {
			callers.Go(func() {
				err := c.For(string(rune('A'+i))).Do(t.Context(), func(context.Context) error { <-release; return nil })
				if errors.Is(err, limitful.ErrGroupCapacityReached) {
					refused.Add(1)
				}
			})
		}
		synctest.Wait()
		if s := c.Snapshot(); s.ActiveGroups != 3 || s.PeakActiveGroups != 3 || s.InFlight != 3 || refused.Load() != 47 {
			t.Errorf("%d refused, %+v", refused.Load(), s)
		}
		close(release)
		callers.Wait()
		c.Close(limitful.Drain)
	})
}

// DGC-018: the global ceiling bounds the jobs of all groups, and the longest
// waiting one goes next.
// DGC-019: a snapshot says what bounds the running jobs.
func TestDynamicGlobalCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTenants(t, slotsFor(2), time.Minute, 10, limitful.WithGlobalConcurrency(1))
		running := hold(t.Context(), c.For("a"))
		started := make(startLog, 10)
		for _, job := range []string{"b 1", "a 1", "c 1", "b 2"} {
			submit(t.Context(), c.For(job[:1]), started.job(job))
			synctest.Wait()
		}
		if s := c.Snapshot(); s.InFlight != 1 || s.Bound != limitful.BoundConfigured || s.MaxInFlight != 1 {
			t.Errorf("unexpected snapshot %+v", s)
		}
		running.finish(nil)
		c.Close(limitful.Drain)
		started.want(t, "b 1", "a 1", "c 1", "b 2")

		free := newTenants(t, slotsFor(2), time.Minute, 10)
		for _, key := range []string{"a", "b", "c"} {
			wantNil(t, free.For(key).Do(t.Context(), nothing))
		}
		if s := free.Snapshot(); s.Bound != limitful.BoundComputed || s.MaxInFlight != 6 {
			t.Errorf("unexpected bound %v of %d", s.Bound, s.MaxInFlight)
		}
		free.Close(limitful.Drain)
	})
}

// DGC-022: no job and no group is accepted once Close has begun.
// DGC-023: Close shuts every group down in its mode and returns when all are
// done, within one graceful period.
func TestDynamicClose(t *testing.T) {
	for _, mode := range []limitful.ShutdownMode{limitful.Drain, limitful.CancelPending} {
		t.Run(mode.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newTenants(t, slotsFor(1), time.Minute, 10, limitful.WithGracefulShutdownPeriod(time.Minute))
				var held []*heldJob
				var queued []<-chan error
				for _, key := range []string{"a", "b", "c"} {
					held = append(held, hold(t.Context(), c.For(key)))
					queued = append(queued, submit(t.Context(), c.For(key), nothing))
				}
				synctest.Wait()
				go c.Close(mode)
				synctest.Wait()
				for _, key := range []string{"a", "new"} {
					wantRefusal(t, c.For(key).Do(t.Context(), mustNotRun(t)), limitful.ErrClosed, "")
				}
				held[0].finish(nil)
				synctest.Wait()
				for i, outcome := range queued {
					switch {
					case mode == limitful.Drain && i == 0:
						wantNil(t, <-outcome)
					default: // cancelled now or when the period ends
						wantRefusal(t, <-outcome, limitful.ErrCancelled, limitful.Queued)
					}
				}
				wantNil(t, <-held[0].outcome)
				for _, h := range held[1:] {
					wantRefusal(t, <-h.outcome, limitful.ErrCancelled, limitful.Executing)
				}
				select {
				case <-c.Done():
					t.Error("closed while functions run")
				default:
				}
				held[1].finish(nil)
				held[2].finish(nil)
				<-c.Done()
			})
		})
	}
}

// Close during the creation of a group refuses its jobs.
func TestCloseDuringCreation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(string) limitful.GroupConfig {
			<-gate
			return slotsFor(1)
		}, time.Minute, 10)
		if err != nil {
			t.Fatal(err)
		}
		outcome := submit(t.Context(), c.For("a"), mustNotRun(t))
		synctest.Wait()
		c.Close(limitful.Drain)
		close(gate)
		wantRefusal(t, <-outcome, limitful.ErrClosed, "")
		if n := c.Snapshot().ActiveGroups; n != 0 {
			t.Errorf("%d groups left", n)
		}
	})
}

// A job whose context has ended is refused without a group of its own.
func TestEndedContextCreatesNoGroup(t *testing.T) {
	c := newTenants(t, slotsFor(1), time.Minute, 1)
	defer c.Close(limitful.Drain)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	wantRefusal(t, c.For("a").Do(ctx, mustNotRun(t)), limitful.ErrCancelled, limitful.Queued)
	if n := c.Snapshot().ActiveGroups; n != 0 {
		t.Errorf("%d groups created", n)
	}
}

// Caller code never runs under the lock: the selector, the policy, the key's
// String method and the observer may all use the controller.
func TestDynamicCallbacksRunWithoutTheLock(t *testing.T) {
	var c *limitful.DynamicGroupController[string, chattyKey]
	look := func() { c.Snapshot() }
	c, err := limitful.NewDynamicGroupControllerFunc(
		func(id string) chattyKey { look(); return chattyKey{id, &look} },
		func(chattyKey) limitful.GroupConfig { look(); return slotsFor(1) },
		time.Nanosecond, 1, limitful.WithObserver(func(limitful.Event) { look() }))
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "c"} {
		wantNil(t, c.For(id).Do(t.Context(), nothing))
		for now := time.Now(); !time.Now().After(now); { // at least the time to live
		}
	}
	c.Close(limitful.Drain)
}

type chattyKey struct {
	id   string
	look *func()
}

func (k chattyKey) String() string { (*k.look)(); return k.id }

// DGC-007: the time to live and the limit on groups are required.
// DGC-008: neither can be infinite.
// DGC-032: what both kinds of group share can be set on either.
// DGC-033: an option of the other kind of group does not compile.
// DGC-035: nor does a policy without a queue bound, and a zero one is refused.
func TestDynamicConfiguration(t *testing.T) {
	valid := slotsFor(1, limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(2),
		limitful.WithPreAdmissionTimeout(1), limitful.WithQueueWaitTimeout(1), limitful.WithExecutionTimeout(1),
		limitful.WithClock(limitfultest.NewManualClock(time.Time{})))
	for name, test := range map[string]struct {
		key        func(string) string
		group      limitful.GroupConfig
		timeToLive time.Duration
		limit      int
		option     limitful.DynamicOption
		want       string
	}{
		"valid":              {sameKey, valid, 1, 1, limitful.WithGlobalConcurrency(1), ""},
		"no selector":        {nil, valid, 1, 1, nil, "groupBy"},
		"no time to live":    {sameKey, valid, 0, 1, nil, "idleTimeToLive"},
		"no limit":           {sameKey, valid, 1, 0, nil, "maxActiveGroups"},
		"negative limit":     {sameKey, valid, 1, -1, nil, "maxActiveGroups"},
		"zero policy":        {sameKey, limitful.GroupConfig{}, 1, 1, nil, "ConcurrencyGroup"},
		"no slots":           {sameKey, slotsFor(0), 1, 1, nil, "limit: must be positive"},
		"zero bound":         {sameKey, limitful.ConcurrencyGroup(1, limitful.QueueBound{}), 1, 1, nil, "MaxQueued"},
		"negative bound":     {sameKey, limitful.ConcurrencyGroup(1, limitful.MaxQueued(-1)), 1, 1, nil, "MaxQueued"},
		"second bound":       {sameKey, slotsFor(1, limitful.WithMaxQueued(5)), 1, 1, nil, "WithMaxQueued"},
		"own grace period":   {sameKey, slotsFor(1, limitful.WithGracefulShutdownPeriod(1)), 1, 1, nil, "WithGracefulShutdownPeriod"},
		"own observer":       {sameKey, slotsFor(1, limitful.WithObserver(func(limitful.Event) {})), 1, 1, nil, "WithObserver"},
		"wait, no bound":     {sameKey, slotsFor(1, limitful.WithOverflow(limitful.Wait)), 1, 1, nil, "WithMaxWaiting"},
		"no global slots":    {sameKey, valid, 1, 1, limitful.WithGlobalConcurrency(0), "WithGlobalConcurrency"},
		"no period":          {sameKey, limitful.ThroughputGroup(1, 0, limitful.FixedWindow(), limitful.MaxQueued(1)), 1, 1, nil, "per"},
		"no strategy":        {sameKey, limitful.ThroughputGroup(1, 1, limitful.ThroughputStrategy{}, limitful.MaxQueued(1)), 1, 1, nil, "strategy"},
		"no rate bound":      {sameKey, limitful.ThroughputGroup(1, 1, limitful.FixedWindow(), limitful.QueueBound{}), 1, 1, nil, "MaxQueued"},
		"manual quota":       {sameKey, limitful.ThroughputGroup(1, 1, limitful.FixedWindow(), limitful.MaxQueued(1), limitful.WithQuota(limitful.ManualQuota(1))), 1, 1, nil, "WithQuota"},
		"own rate observer":  {sameKey, limitful.ThroughputGroup(1, 1, limitful.FixedWindow(), limitful.MaxQueued(1), limitful.WithObserver(func(limitful.Event) {})), 1, 1, nil, "WithObserver"},
		"two things at once": {sameKey, slotsFor(0, limitful.WithMaxQueued(5)), 1, 1, nil, "WithMaxQueued"},
	} {
		options := []limitful.DynamicOption{limitful.WithGracefulShutdownPeriod(1)}
		if test.option != nil {
			options = append(options, test.option)
		}
		c, err := limitful.NewDynamicGroupController(test.key, test.group, test.timeToLive, test.limit, options...)
		if test.want == "" {
			wantNil(t, err)
			continue
		}
		if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want mention of %q", name, err, test.want)
		}
	}
	if c, err := limitful.NewDynamicGroupControllerFunc[string, string](sameKey, nil, 1, 1); c != nil || !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("without a policy function: %v", err)
	}
}

// DGC-032: a group may have its own clock. Its timeouts follow it, while the
// ceiling still orders all groups by arrival and the owner's clock decides
// about eviction.
func TestGroupWithItsOwnClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ahead := limitfultest.NewManualClock(time.Now().Add(1000 * time.Hour))
		c, err := limitful.NewDynamicGroupControllerFunc(sameKey, func(id string) limitful.GroupConfig {
			if id == "ahead" {
				return slotsFor(1, limitful.WithClock(ahead), limitful.WithQueueWaitTimeout(time.Minute))
			}
			return slotsFor(1)
		}, time.Minute, 2, limitful.WithGlobalConcurrency(1))
		if err != nil {
			t.Fatal(err)
		}
		running := hold(t.Context(), c.For("normal"))
		started := make(startLog, 10)
		for _, job := range []struct{ key, name string }{{"ahead", "1"}, {"normal", "2"}, {"ahead", "3"}} {
			submit(t.Context(), c.For(job.key), started.job(job.name))
			synctest.Wait()
		}
		elapse(time.Hour) // not on the clock of the queued jobs
		running.finish(nil)
		synctest.Wait()
		started.want(t, "1", "2", "3")

		running = hold(t.Context(), c.For("normal"))
		expired := submit(t.Context(), c.For("ahead"), mustNotRun(t))
		synctest.Wait()
		ahead.Advance(time.Minute)
		wantRefusal(t, <-expired, limitful.ErrTimedOut, limitful.QueueWait)
		ahead.Advance(time.Hour) // not on the owner's clock
		wantRefusal(t, c.For("new").Do(t.Context(), mustNotRun(t)), limitful.ErrGroupCapacityReached, "")
		elapse(time.Minute)
		wantNil(t, submitAndFree(t, c, running))
		c.Close(limitful.Drain)
	})
}

// submitAndFree submits a job of a new key and ends the running one.
func submitAndFree(t *testing.T, c *tenants, running *heldJob) error {
	outcome := submit(t.Context(), c.For("new"), nothing)
	synctest.Wait()
	running.finish(nil)
	return <-outcome
}

// OB-001: a subscription hears about every group and ends with the shutdown.
func TestDynamicSubscription(t *testing.T) {
	c := newTenants(t, slotsFor(1), time.Minute, 2)
	sub := c.Subscribe(10)
	wantNil(t, c.For("a").Do(t.Context(), nothing))
	c.Close(limitful.Drain)
	var kinds []string
	for e := range sub.Events {
		kinds = append(kinds, e.Kind.String()+" "+e.Group)
	}
	if got := strings.Join(kinds, ", "); got != "group-created a, item-complete a" {
		t.Errorf("heard %s", got)
	}
}

func TestConcurrencyBoundNames(t *testing.T) {
	for bound, want := range map[limitful.ConcurrencyBound]string{
		limitful.BoundConfigured: "configured", limitful.BoundComputed: "computed", limitful.Unbounded: "unbounded", 9: "concurrency-bound(9)",
	} {
		if got := bound.String(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}
