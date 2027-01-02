package limitful_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// crowd counts the jobs that run, each of which stays until it is let go.
type crowd struct {
	meter
	release chan struct{}
}

func newCrowd() *crowd { return &crowd{release: make(chan struct{})} }

// join submits a job that counts in every one of the crowds and waits in the
// first.
func join(ctx context.Context, c limitful.Controller, crowds ...*crowd) <-chan error {
	return submit(ctx, c, func(context.Context) error {
		for _, other := range crowds[1:] {
			other.mu.Lock()
			other.running++
			other.peak = max(other.peak, other.running)
			other.mu.Unlock()
		}
		crowds[0].during(func() { <-crowds[0].release })
		for _, other := range crowds[1:] {
			other.mu.Lock()
			other.running--
			other.mu.Unlock()
		}
		return nil
	})
}

func (c *crowd) want(t *testing.T, what string, running, peak int) {
	t.Helper()
	synctest.Wait()
	if r, p, _ := c.read(); r != running || p != peak {
		t.Errorf("%s: %d run and at most %d did, want %d and %d", what, r, p, running, peak)
	}
}

func drain(t *testing.T, jobs []<-chan error, crowds ...*crowd) {
	t.Helper()
	for _, c := range crowds {
		close(c.release)
	}
	for _, done := range jobs {
		wantNil(t, <-done)
	}
}

// SP-001, SP-004: the limit of a group and the ceiling across groups hold over
// all instances together.
func TestGroupedControllersShareTheirLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all, card, bank := newCrowd(), newCrowd(), newCrowd()
		var jobs []<-chan error
		var controllers []*limitful.GroupedRateController[string]
		for _, scope := range newOutage(t, 2).instances {
			c := newGrouped(t, cardAndBank(2, 2), limitful.WithGlobalConcurrency(3), limitful.WithSynchronization(scope))
			controllers = append(controllers, c)
			for range 4 {
				jobs = append(jobs, join(t.Context(), c.For("card"), card, all), join(t.Context(), c.For("bank"), bank, all))
			}
		}
		synctest.Wait()
		_, peak, _ := all.read()
		_, cards, _ := card.read()
		_, banks, _ := bank.read()
		if peak != 3 || cards > 2 || banks > 2 {
			t.Errorf("%d ran together, %d cards and %d banks", peak, cards, banks)
		}
		drain(t, jobs, card, bank)
		if _, peak, _ := all.read(); peak != 3 {
			t.Errorf("%d ran together in the end", peak)
		}
		for _, c := range controllers {
			c.Close(limitful.Drain)
		}
	})
}

// SP-001, SP-004: the same for the groups of keys.
func TestDynamicControllersShareTheirLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := newCrowd()
		keys := map[string]*crowd{"a": newCrowd(), "b": newCrowd(), "c": newCrowd()}
		var jobs []<-chan error
		var controllers []*tenants
		for _, scope := range newOutage(t, 2).instances {
			c := newTenants(t, slotsFor(1), time.Minute, 10, limitful.WithGlobalConcurrency(2), limitful.WithSynchronization(scope))
			controllers = append(controllers, c)
			for key, running := range keys {
				for range 2 {
					jobs = append(jobs, join(t.Context(), c.For(key), running, all))
				}
			}
		}
		synctest.Wait()
		all.mu.Lock()
		if all.running != 2 || all.peak != 2 {
			t.Errorf("%d run together, at most %d", all.running, all.peak)
		}
		all.mu.Unlock()
		drain(t, jobs, keys["a"], keys["b"], keys["c"])
		for key, running := range keys {
			if _, peak, runs := running.read(); peak != 1 || runs != 4 {
				t.Errorf("key %s: %d at once, %d runs", key, peak, runs)
			}
		}
		if _, peak, _ := all.read(); peak != 2 {
			t.Errorf("%d ran together", peak)
		}
		for _, c := range controllers {
			c.Close(limitful.Drain)
		}
	})
}

// SP-002: the starts of one key on two instances together keep its rate, also
// under a ceiling.
func TestDynamicControllersShareARate(t *testing.T) {
	for name, options := range map[string][]limitful.DynamicOption{
		"rate":    nil,
		"ceiling": {limitful.WithGlobalConcurrency(10)},
	} {
		bubble(name, t, func(t *testing.T) {
			policy := limitful.ThroughputGroup(4, time.Second, limitful.FixedWindow(), limitful.MaxQueued(20))
			both := &startsPerSecond{began: time.Now()}
			var jobs []<-chan error
			var controllers []*tenants
			for _, scope := range newOutage(t, 2).instances {
				c := newTenants(t, policy, time.Minute, 10, append(options, limitful.WithSynchronization(scope))...)
				controllers = append(controllers, c)
				for range 6 {
					jobs = append(jobs, submit(t.Context(), c.For("a"), both.note))
				}
			}
			for _, done := range jobs {
				wantNil(t, <-done)
			}
			for second := range 3 {
				both.want(t, second, 4)
			}
			for _, c := range controllers {
				c.Close(limitful.Drain)
			}
		})
	}
}

// SP-018, SP-019, SP-030: without the backend each instance goes on with its
// part of every limit, and afterwards one alone may use the whole again.
func TestGroupsGoOnDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := newOutage(t, 2)
		var seen recorder
		var controllers []*limitful.GroupedRateController[string]
		for _, scope := range backend.instances {
			controllers = append(controllers, newGrouped(t, cardAndBank(4, 4),
				limitful.WithGlobalConcurrency(6), limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe)))
		}
		backend.set(true)
		var jobs []<-chan error
		var crowds []*crowd
		for _, c := range controllers {
			card, bank := newCrowd(), newCrowd()
			crowds = append(crowds, card, bank)
			all := newCrowd()
			for range 4 {
				jobs = append(jobs, join(t.Context(), c.For("card"), card, all), join(t.Context(), c.For("bank"), bank, all))
			}
			synctest.Wait()
			if running, _, _ := card.read(); running > 2 {
				t.Errorf("%d cards run during the outage", running)
			}
			all.mu.Lock()
			if all.running != 3 {
				t.Errorf("%d run during the outage, want half of the ceiling", all.running)
			}
			all.mu.Unlock()
		}
		backend.set(false)
		drain(t, jobs, crowds...)
		card := newCrowd()
		jobs = nil
		for range 5 {
			jobs = append(jobs, join(t.Context(), controllers[0].For("card"), card))
		}
		card.want(t, "after the outage", 4, 4)
		drain(t, jobs, card)
		for _, c := range controllers {
			c.Close(limitful.Drain)
		}
		if down, up := seen.of(limitful.Degraded), seen.of(limitful.Recovered); len(down) != 2 || len(up) != 2 {
			t.Errorf("outage announced %v, its end %v", down, up)
		}
	})
}

// Close waits until a claim that is under way is answered, and gives back what
// a late answer grants.
func TestGroupsCloseDuringAClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newGrouped(t, cardAndBank(2, 2), limitful.WithGlobalConcurrency(3), limitful.WithSynchronization(scope))
		late := submit(t.Context(), c.For("card"), mustNotRun(t))
		q := <-scope.questions
		if q.claim.Group != "card" || q.claim.Limit != 2 || q.claim.GlobalConcurrency != 3 || q.claim.Per != 0 {
			t.Errorf("claimed %+v", q.claim)
		}
		closed := make(chan struct{})
		go func() { c.Close(limitful.CancelPending); close(closed) }()
		wantRefusal(t, settled(t, late), limitful.ErrCancelled, limitful.Queued)
		synctest.Wait()
		if isClosed(closed) {
			t.Error("Close did not wait for the claim")
		}
		q.grant()
		<-closed
		scope.wantBack(t, 0, 1)
	})
}

// A claim holds room under the ceiling, and after a notification the job that
// has waited longest is asked about first.
func TestTheCeilingCountsClaims(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newGrouped(t, cardAndBank(2, 2), limitful.WithGlobalConcurrency(1), limitful.WithSynchronization(scope))
		card := submit(t.Context(), c.For("card"), nothing)
		synctest.Wait()
		bank := submit(t.Context(), c.For("bank"), nothing)
		if n := scope.open(); n != 1 {
			t.Fatalf("%d claims under a ceiling of one", n)
		}
		(<-scope.questions).deny(0)
		q := <-scope.questions
		if q.claim.Group != "bank" {
			t.Errorf("after the denial %q was asked about", q.claim.Group)
		}
		q.deny(0)
		for range 20 {
			synctest.Wait()
			scope.notify()
			q = <-scope.questions
			if q.claim.Group != "card" {
				t.Fatalf("after a notification %q was asked about first", q.claim.Group)
			}
			q.deny(0)
			(<-scope.questions).deny(0)
		}
		synctest.Wait()
		scope.notify()
		for _, done := range []<-chan error{card, bank} {
			(<-scope.questions).grant()
			wantNil(t, settled(t, done))
		}
		c.Close(limitful.Drain)
		scope.wantBack(t, 2, 0)
	})
}

// A group may be evicted while a claim of a cancelled job is still under way.
// The late grant is given back, and only then is its room under the ceiling
// free.
func TestEvictionBeforeALateAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newTenants(t, slotsFor(1), time.Second, 1, limitful.WithGlobalConcurrency(1), limitful.WithSynchronization(scope))
		ctx, cancel := context.WithCancel(t.Context())
		gone := submit(ctx, c.For("a"), mustNotRun(t))
		old := <-scope.questions
		cancel()
		wantRefusal(t, settled(t, gone), limitful.ErrCancelled, limitful.Queued)
		time.Sleep(2 * time.Second)
		next := submit(t.Context(), c.For("b"), nothing)
		if n := scope.open(); n != 0 {
			t.Errorf("%d claims while the ceiling is taken", n)
		}
		if s := c.Snapshot(); s.EvictedGroups != 1 || s.ActiveGroups != 1 {
			t.Errorf("%+v", s)
		}
		old.grant()
		q := <-scope.questions
		if q.claim.Group != "b" {
			t.Errorf("claimed %+v", q.claim)
		}
		q.grant()
		wantNil(t, settled(t, next))
		c.Close(limitful.Drain)
		scope.wantBack(t, 1, 1)
	})
}

// A throughput group cannot be shared with what a claim does not carry, and a
// scope must have what the groups need.
func TestGroupsRefuseWhatAScopeCannotDo(t *testing.T) {
	shared := limitful.WithSynchronization(newManualScope())
	rate := func(options ...limitful.ThroughputOption) limitful.GroupConfig {
		return limitful.ThroughputGroup(1, time.Second, limitful.FixedWindow(), limitful.MaxQueued(1), options...)
	}
	for name, test := range map[string]struct {
		group limitful.GroupConfig
		scope limitful.DynamicOption
		want  []string
	}{
		"smooth":   {rate(limitful.WithSmooth(true)), shared, []string{"WithSmooth"}},
		"spaced":   {rate(limitful.WithMinimumStartSpacing(1)), shared, []string{"WithMinimumStartSpacing"}},
		"adapted":  {slotsFor(1, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1))), shared, []string{"WithAdaptive", "WithSynchronization"}},
		"weak":     {slotsFor(1), limitful.WithSynchronization(weakScope{newManualScope()}), []string{"DynamicGroupController", "AtomicGroupedClaim"}},
		"timeless": {rate(), limitful.WithSynchronization(timelessScope{newManualScope()}), []string{"AuthoritativeTime"}},
	} {
		_, err := limitful.NewDynamicGroupController(sameKey, test.group, 1, 1, test.scope)
		wantMentions(t, name, err, test.want)
	}
	_, err := limitful.NewGroupedRateController(cardAndBank(1, 1), limitful.WithSynchronization(weakScope{newManualScope()}))
	wantMentions(t, "static", err, []string{"GroupedRateController", "Leases"})
	adapted := cardAndBank(1, 1, limitful.WithAdaptive(limitful.DefaultOverclockPolicy(1)))
	_, err = limitful.NewGroupedRateController(adapted, shared)
	wantMentions(t, "static adapted", err, []string{"WithAdaptive", "WithSynchronization"})

	c, err := limitful.NewDynamicGroupControllerFunc(sameKey,
		func(string) limitful.GroupConfig { return rate(limitful.WithSmooth(true)) }, time.Minute, 1, shared)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(limitful.Drain)
	err = c.For("a").Do(t.Context(), mustNotRun(t))
	if !errors.Is(err, limitful.ErrGroupResolutionFailed) || !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("got %v", err)
	}
}

// Random keys of both kinds, cancellation at any time, evictions and outages:
// every job ends, no key runs more than its limit while the backend is there,
// and afterwards the whole ceiling is free again.
func TestSharedGroupsUnderRandomUse(t *testing.T) {
	const ceiling = 3
	for seed := range uint64(60) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 11))
			backend := newOutage(t, 2)
			policy := func(key string) limitful.GroupConfig {
				if key < "2" {
					return slotsFor(1)
				}
				return limitful.ThroughputGroup(2, time.Second, limitful.SlidingWindow(), limitful.MaxQueued(10))
			}
			var controllers []*tenants
			for _, scope := range backend.instances {
				c, err := limitful.NewDynamicGroupControllerFunc(sameKey, policy, time.Second, 3,
					limitful.WithGlobalConcurrency(ceiling), limitful.WithSynchronization(scope))
				if err != nil {
					t.Fatal(err)
				}
				controllers = append(controllers, c)
			}
			all := newCrowd()
			var ending sync.WaitGroup
			for range 60 {
				c := controllers[random.IntN(2)]
				key := strconv.Itoa(random.IntN(4))
				patience := time.Duration(random.Int64N(int64(5 * time.Second)))
				work := time.Duration(random.Int64N(int64(time.Second / 2)))
				ending.Go(func() {
					ctx, cancel := context.WithTimeout(t.Context(), patience)
					defer cancel()
					err := c.For(key).Do(ctx, func(context.Context) error {
						all.during(func() { time.Sleep(work) })
						return nil
					})
					if err != nil && !errors.Is(err, limitful.ErrCancelled) &&
						!errors.Is(err, limitful.ErrGroupCapacityReached) && !errors.Is(err, limitful.ErrQueueFull) {
						t.Errorf("seed %d: %v", seed, err)
					}
				})
				time.Sleep(time.Duration(random.Int64N(int64(time.Second / 4))))
				if seed%3 == 0 && random.IntN(15) == 0 {
					backend.set(!backend.isDown())
				}
			}
			ending.Wait()
			backend.set(false)
			if _, peak, _ := all.read(); seed%3 != 0 && peak > ceiling {
				t.Errorf("seed %d: %d ran together", seed, peak)
			}
			time.Sleep(5 * time.Second)
			for _, c := range controllers {
				free := newCrowd()
				var jobs []<-chan error
				for _, key := range []string{"0", "1", "2"} {
					jobs = append(jobs, join(t.Context(), c.For(key), free))
				}
				synctest.Wait()
				if running, _, _ := free.read(); running != ceiling {
					t.Errorf("seed %d: only %d of %d run afterwards", seed, running, ceiling)
				}
				drain(t, jobs, free)
				c.Close(limitful.Drain)
			}
		})
	}
}
