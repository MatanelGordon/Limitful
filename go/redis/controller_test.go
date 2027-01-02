package redis_test

import (
	"context"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

// gauge counts the jobs that run now, at most so far, and in all.
type gauge struct {
	mu                 sync.Mutex
	running, peak, all int
}

func (g *gauge) enter() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.running++
	g.all++
	g.peak = max(g.peak, g.running)
}

func (g *gauge) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.running--
}

// restart returns what was seen since the last call.
func (g *gauge) restart() (peak, started int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	peak, started = g.peak, g.all
	g.peak, g.all = g.running, 0
	return peak, started
}

// replica is one process of an application whose controller is never idle.
type replica struct {
	*limitful.RateController
	provider limitful.SynchronizationProvider
	gauge    gauge
	stop     func() // ends the load and waits for the jobs under way
}

// serve starts a replica with more callers than the limit has slots.
func serve(t *testing.T, provider limitful.SynchronizationProvider, limit int, total *gauge, job func()) *replica {
	t.Helper()
	controller, err := limitful.NewRateController(limit, limitful.WithMaxQueued(100),
		limitful.WithSynchronization(provider.Scope("payments")))
	if err != nil {
		t.Fatal(err)
	}
	r := &replica{RateController: controller, provider: provider}
	ending := make(chan struct{})
	var callers sync.WaitGroup
	for range 3 * limit {
		callers.Go(func() {
			for {
				select {
				case <-ending:
					return
				default:
				}
				err := r.Do(context.Background(), func(context.Context) error {
					r.gauge.enter()
					total.enter()
					defer total.leave()
					defer r.gauge.leave()
					job()
					return nil
				})
				if err != nil {
					t.Errorf("Do: %v", err)
					return
				}
			}
		})
	}
	r.stop = sync.OnceFunc(func() {
		close(ending)
		callers.Wait()
	})
	t.Cleanup(func() {
		r.stop()
		r.Close(limitful.Drain)
		r.provider.Close()
	})
	return r
}

func brief() { <-time.After(time.Duration(1+rand.IntN(50)) * time.Millisecond) }

// SP-029, SP-030, RDS-010, RDS-011, LC-007: two replicas never run more than
// the limit together, neither before, during nor after an outage. The outage
// stops neither, and nothing of a closed replica stays in Redis.
func TestControllersShareTheLimit(t *testing.T) {
	const limit = 6
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		var total gauge
		first, second := r.accurate(), r.accurate()
		pass(10 * time.Second)
		a, b := serve(t, first, limit, &total, brief), serve(t, second, limit, &total, brief)
		events := a.Subscribe(1 << 16)
		pass(10 * time.Second)
		if peak, _ := total.restart(); peak != limit {
			t.Errorf("peak of %d, want the limit of %d", peak, limit)
		}

		r.goDown()
		pass(time.Second) // the jobs of before have ended
		total.restart()
		a.gauge.restart()
		b.gauge.restart()
		pass(time.Minute)
		for name, one := range map[string]*replica{"a": a, "b": b} {
			if peak, started := one.gauge.restart(); peak != limit/2 || started < 1000 {
				t.Errorf("%s: peak of %d and %d starts during the outage, want a peak of %d", name, peak, started, limit/2)
			}
		}

		r.comeBack()
		pass(10 * time.Second)
		if peak, _ := total.restart(); peak != limit {
			t.Errorf("peak of %d until the recovery, limit %d", peak, limit)
		}
		b.stop()
		a.gauge.restart()
		pass(10 * time.Second)
		if peak, _ := a.gauge.restart(); peak != limit {
			t.Errorf("peak of %d alone, want the whole limit of %d", peak, limit)
		}
		var health []limitful.EventKind
		for _, kind := range received(events) {
			if kind == limitful.Degraded || kind == limitful.Reconciling || kind == limitful.Recovered {
				health = append(health, kind)
			}
		}
		if want := []limitful.EventKind{limitful.Degraded, limitful.Reconciling, limitful.Recovered}; !slices.Equal(health, want) {
			t.Errorf("events: got %v, want %v", health, want)
		}

		a.stop()
		for _, one := range []*replica{a, b} {
			one.Close(limitful.Drain)
			one.provider.Close()
		}
		wantNoClaims(t, r)
	})
}

// SP-024, SP-018: loose replicas divide the limit, and an outage changes
// nothing.
func TestControllersDivideTheLimit(t *testing.T) {
	const limit = 6
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		var total gauge
		first, second := r.loose(), r.loose()
		pass(time.Minute)
		replicas := []*replica{
			serve(t, first, limit, &total, brief),
			serve(t, second, limit, &total, brief),
		}
		check := func(when string) {
			pass(10 * time.Second)
			for i, one := range replicas {
				if peak, started := one.gauge.restart(); peak != limit/2 || started < 100 {
					t.Errorf("%s: peak of %d and %d starts in replica %d, want a peak of %d", when, peak, started, i, limit/2)
				}
			}
			if peak, _ := total.restart(); peak > limit {
				t.Errorf("%s: peak of %d, limit %d", when, peak, limit)
			}
		}
		check("healthy")
		r.goDown()
		check("during the outage")
		r.comeBack()
		check("after the recovery")
	})
}

// SP-026: a grouped controller on a loose synchronizer sends Redis nothing for
// a job, and each instance enforces its part of every group limit and of the
// ceiling across groups.
func TestGroupedControllersDivideEveryLimit(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		first, second := r.loose(), r.loose()
		pass(time.Minute)
		var replicas []*groupedReplica
		for _, provider := range []*lfredis.LooseRedisSynchronization{first, second} {
			replicas = append(replicas, startGrouped(t, provider))
		}
		r.heard()

		// No time passes from here on, so no heartbeat is sent either. Each
		// replica fills one group first, which stops at half of its limit of 4,
		// and then the other, which stops where half of the ceiling of 6 is.
		for i, order := range [][2]string{{"card", "bank"}, {"bank", "card"}} {
			one := replicas[i]
			one.submit(order[0], 10)
			one.want(t, i, order[0]+" alone", map[string]int{order[0]: 2, order[1]: 0})
			one.submit(order[1], 10)
			one.want(t, i, "both groups", map[string]int{order[0]: 2, order[1]: 1})
		}
		for _, one := range replicas {
			one.finish()
		}
		if n := countEvals(r.heard()); n != 0 {
			t.Errorf("%d calls to Redis", n)
		}
	})
}

// groupedReplica is a controller with the groups "card" and "bank", whose jobs
// run until finish.
type groupedReplica struct {
	controller *limitful.GroupedRateController[string]
	gauges     map[string]*gauge
	release    chan struct{}
	callers    sync.WaitGroup
	t          *testing.T
}

// startGrouped returns a replica with 4 slots in each group and 6 in all.
func startGrouped(t *testing.T, provider limitful.SynchronizationProvider) *groupedReplica {
	t.Helper()
	var groups []limitful.Group[string]
	for _, name := range []string{"card", "bank"} {
		groups = append(groups, limitful.NewGroup(name, 4, func(input string) bool { return input == name }))
	}
	controller, err := limitful.NewGroupedRateController(groups, limitful.WithGlobalConcurrency(6),
		limitful.WithSynchronization(provider.Scope("payments")))
	if err != nil {
		t.Fatal(err)
	}
	return &groupedReplica{
		controller: controller, gauges: map[string]*gauge{"card": {}, "bank": {}},
		release: make(chan struct{}), t: t,
	}
}

func (g *groupedReplica) submit(group string, jobs int) {
	running := g.gauges[group]
	for range jobs {
		g.callers.Go(func() {
			if err := g.controller.For(group).Do(g.t.Context(), func(context.Context) error {
				running.enter()
				defer running.leave()
				<-g.release
				return nil
			}); err != nil {
				g.t.Errorf("Do: %v", err)
			}
		})
	}
	synctest.Wait()
}

func (g *groupedReplica) want(t *testing.T, replica int, when string, jobs map[string]int) {
	t.Helper()
	for group, want := range jobs {
		running := g.gauges[group]
		running.mu.Lock()
		got := running.running
		running.mu.Unlock()
		if got != want {
			t.Errorf("replica %d, %s: %d jobs of %q run, want %d", replica, when, got, group, want)
		}
	}
}

// finish lets every job run to its end. No group ever ran more than its part.
func (g *groupedReplica) finish() {
	close(g.release)
	g.callers.Wait()
	g.controller.Close(limitful.Drain)
	for group, running := range g.gauges {
		if peak, _ := running.restart(); peak > 2 {
			g.t.Errorf("%d jobs of %q ran together, want at most 2", peak, group)
		}
	}
}

// LC-007: a shutdown that cuts jobs short gives their claims back, also if the
// application closes the synchronizer without waiting for them.
func TestCloseLeavesNoClaim(t *testing.T) {
	forever := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
	for name, end := range map[string]func(*limitful.RateController, limitful.SynchronizationProvider){
		"controller first": func(c *limitful.RateController, p limitful.SynchronizationProvider) {
			c.Close(limitful.CancelPending)
			p.Close()
		},
		"synchronizer first": func(c *limitful.RateController, p limitful.SynchronizationProvider) {
			p.Close()
			c.Close(limitful.CancelPending)
		},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				p := r.accurate()
				c, err := limitful.NewRateController(2, limitful.WithMaxQueued(10), limitful.WithSynchronization(p.Scope("payments")))
				if err != nil {
					t.Fatal(err)
				}
				var callers sync.WaitGroup
				for range 5 {
					callers.Go(func() {
						if err := c.Do(t.Context(), forever); err == nil {
							t.Error("a job ended by itself")
						}
					})
				}
				synctest.Wait()
				if got := len(r.members(r.key("}:claims:"))); got != 2 {
					t.Errorf("%d claims, want 2", got)
				}
				end(c, p)
				callers.Wait()
				wantNoClaims(t, r)
			})
		})
	}
}

func wantNoClaims(t *testing.T, r *fakeRedis) {
	t.Helper()
	for _, key := range r.Keys() {
		if strings.Contains(key, "claims") {
			t.Errorf("left behind: %s %v", key, r.members(key))
		}
	}
}
