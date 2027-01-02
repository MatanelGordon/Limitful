package limitful_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// outage is a backend that several instances lose and get back at the same
// time. Meanwhile each of them decides with its own part of a limit.
type outage struct {
	mu        sync.Mutex
	down      bool
	instances []*instance
}

// instance is the scope of one process.
type instance struct {
	*limitful.InMemoryScope
	part    *limitful.InMemoryScope
	outage  *outage
	changed func()
}

func newOutage(t *testing.T, instances int) *outage {
	t.Helper()
	o := &outage{}
	backend, err := limitful.NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	for i := range instances {
		if i > 0 {
			backend = joinSync(t, backend)
		}
		own, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		o.instances = append(o.instances, &instance{
			InMemoryScope: inMemory(backend, "shared"), part: inMemory(own, "shared"), outage: o,
		})
	}
	return o
}

func inMemory(p *limitful.InMemorySynchronization, name string) *limitful.InMemoryScope {
	return p.Scope(name).(*limitful.InMemoryScope)
}

func (o *outage) isDown() bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.down
}

func (o *outage) set(down bool) {
	o.mu.Lock()
	o.down = down
	o.mu.Unlock()
	for _, i := range o.instances {
		i.changed()
	}
}

func (i *instance) Snapshot() limitful.ProviderSnapshot {
	if n := len(i.outage.instances); i.outage.isDown() {
		return limitful.ProviderSnapshot{LiveInstances: n, LimitDivisor: n, Degraded: true}
	}
	return i.InMemoryScope.Snapshot()
}

func (i *instance) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	n := len(i.outage.instances)
	if i.outage.isDown() {
		decision, err := i.part.ClaimPart(ctx, claim, n)
		if decision.Granted != nil {
			err = i.InMemoryScope.Adopt(claim, 1) // at the latest when the backend is back
		}
		return decision, err
	}
	decision, err := i.InMemoryScope.Claim(ctx, claim)
	if decision.Granted != nil {
		err = i.part.Adopt(claim, n)
	}
	return decision, err
}

func (i *instance) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	return errors.Join(i.part.Release(ctx, grant), i.InMemoryScope.Release(ctx, grant))
}

func (i *instance) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	return errors.Join(i.part.Withdraw(ctx, grant), i.InMemoryScope.Withdraw(ctx, grant))
}

func (i *instance) Notify(changed func()) func() {
	i.changed = changed
	stopPart, stop := i.part.Notify(changed), i.InMemoryScope.Notify(changed)
	return func() { stopPart(); stop() }
}

// startsPerSecond counts starts by the second after its creation.
type startsPerSecond struct {
	began time.Time
	mu    sync.Mutex
	n     [10]int
}

func (s *startsPerSecond) note(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n[int(time.Since(s.began)/time.Second)]++
	return nil
}

func (s *startsPerSecond) want(t *testing.T, second, want int) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if got := s.n[second]; got != want {
		t.Errorf("second %d: %d starts, want %d", second, got, want)
	}
}

// SP-002, SP-027: the starts of two controllers on one scope together keep the
// rate, neither starves, and no credit is lost.
func TestThroughputControllersShareOneRate(t *testing.T) {
	for name, test := range map[string]struct {
		strategy limitful.ThroughputStrategy
		starts   []int // by second
	}{
		"fixed":   {limitful.FixedWindow(), []int{4, 4, 4, 4}},
		"sliding": {limitful.SlidingWindow(), []int{4, 4, 4, 4}},
		"bucket":  {limitful.TokenBucket(4), []int{7, 4, 4, 1}},
	} {
		bubble(name, t, func(t *testing.T) {
			both := &startsPerSecond{began: time.Now()}
			var all []<-chan error
			var controllers []*limitful.ThroughputController
			for _, scope := range newOutage(t, 2).instances {
				c := newThroughput(t, 4, time.Second, test.strategy, limitful.WithSynchronization(scope))
				controllers = append(controllers, c)
				for range 8 {
					all = append(all, submit(t.Context(), c, both.note))
				}
			}
			for _, done := range all {
				wantNil(t, <-done)
			}
			for second, want := range test.starts {
				both.want(t, second, want)
			}
			for _, c := range controllers {
				c.Close(limitful.Drain)
			}
		})
	}
}

// SP-018, SP-019, SP-030: without the backend each instance goes on at its part
// of the rate, and afterwards both share the whole rate again.
func TestThroughputGoesOnDuringAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		backend := newOutage(t, 2)
		var seen recorder
		starts := [2]*startsPerSecond{{began: time.Now()}, {began: time.Now()}}
		var controllers [2]*limitful.ThroughputController
		for i, scope := range backend.instances {
			controllers[i] = newThroughput(t, 8, time.Second, limitful.FixedWindow(),
				limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		}
		second := func(n int) {
			time.Sleep(time.Until(starts[0].began.Add(time.Duration(n) * time.Second)))
		}
		for range 12 {
			submit(t.Context(), controllers[0], starts[0].note)
		}
		second(1) // the first one starts its last four
		synctest.Wait()
		starts[0].want(t, 0, 8)
		second(2)
		backend.set(true)
		for i, c := range controllers {
			for range 11 {
				submit(t.Context(), c, starts[i].note)
			}
		}
		second(4)
		synctest.Wait()
		backend.set(false)
		second(6)
		synctest.Wait()
		for i := range starts {
			starts[i].want(t, 2, 4)
			starts[i].want(t, 3, 4)
			starts[i].want(t, 4, 3)
		}
		submitted := submit(t.Context(), controllers[1], nothing)
		for range 7 {
			submit(t.Context(), controllers[1], nothing)
		}
		wantNil(t, settled(t, submitted))
		synctest.Wait()
		if s := controllers[1].Snapshot(); s.Queued != 0 {
			t.Errorf("after the outage one instance gets %d less than the rate", s.Queued)
		}
		for _, c := range controllers {
			c.Close(limitful.Drain)
		}
		if down, up := seen.of(limitful.Degraded), seen.of(limitful.Recovered); len(down) != 2 || down[0].Current != 2 || len(up) != 2 {
			t.Errorf("outage announced %v, its end %v", down, up)
		}
	})
}

// A job that leaves while the scope decides spends nothing, and Close waits
// until a late grant is given back. A job that has started gives nothing back.
func TestThroughputCloseDuringAClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		var seen recorder
		c := newThroughput(t, 3, time.Second, limitful.SlidingWindow(),
			limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		started := submitWith(t.Context(), c, limitful.JobOptions{Cost: new(2)}, nothing)
		q := <-scope.questions
		if q.claim.Cost != 2 || q.claim.Limit != 3 || q.claim.Per != time.Second || q.claim.Strategy != limitful.SlidingWindow() {
			t.Errorf("claimed %+v", q.claim)
		}
		q.grant()
		wantNil(t, settled(t, started))
		late := submit(t.Context(), c, mustNotRun(t))
		q = <-scope.questions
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
		if spent := seen.of(limitful.CreditsSpent); len(spent) != 1 || spent[0].Size != 2 {
			t.Errorf("spent %v", spent)
		}
	})
}

// A denial holds back the jobs until its time, and each job that it holds back
// says so once. Waiting for the answer is no delay.
func TestThroughputWaitsAsLongAsTheScopeSays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		var seen recorder
		c := newThroughput(t, 2, time.Second, limitful.FixedWindow(),
			limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		first := submit(t.Context(), c, nothing)
		synctest.Wait()
		second := submit(t.Context(), c, nothing)
		asked := []question{<-scope.questions, <-scope.questions}
		synctest.Wait()
		if n := len(seen.of(limitful.EligibilityDelayed)); n != 0 {
			t.Errorf("%d delays before the first answer", n)
		}
		for _, q := range asked {
			q.deny(3 * time.Second)
			synctest.Wait()
		}
		time.Sleep(3*time.Second - 1)
		synctest.Wait()
		if n := scope.open(); n != 0 {
			t.Errorf("%d claims before the time", n)
		}
		time.Sleep(1)
		for _, done := range []<-chan error{first, second} {
			(<-scope.questions).grant()
			wantNil(t, settled(t, done))
		}
		c.Close(limitful.Drain)
		delays := seen.of(limitful.EligibilityDelayed)
		if len(delays) != 2 || delays[0].Duration != 3*time.Second || delays[0].JobID == delays[1].JobID {
			t.Errorf("delays %+v", delays)
		}
	})
}

// No more is asked for at once than can ever be granted at once.
func TestThroughputClaimsAreBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newThroughput(t, 100, time.Second, limitful.TokenBucket(5), limitful.WithMaxQueued(1), limitful.WithSynchronization(scope))
		two := limitful.JobOptions{Cost: new(2)}
		var accepted []<-chan error
		for range 3 {
			accepted = append(accepted, submitWith(t.Context(), c, two, nothing))
			synctest.Wait()
		}
		if n := scope.open(); n != 2 {
			t.Errorf("%d claims for two credits each at a capacity of five", n)
		}
		if c.CanStartNow(two) || c.CanStartNow(limitful.JobOptions{Cost: new(6)}) {
			t.Error("a job goes ahead of one that waits, or costs more than there can be")
		}
		wantRefusal(t, c.Do(t.Context(), nothing), limitful.ErrQueueFull, "")
		for _, done := range accepted {
			(<-scope.questions).grant()
			wantNil(t, settled(t, done))
		}
		if !c.CanStartNow(two) {
			t.Error("as far as this controller knows, a job can start")
		}
		if _, ok := c.EstimatedStartAt(two); ok {
			t.Error("only the scope knows when a job starts")
		}
		c.Close(limitful.Drain)
	})
}

// Another instance may have spent the credits or may have given them back, so a
// controller on a scope proves nothing about a deadline.
func TestThroughputOnAScopeRefusesNoDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newThroughput(t, 1, time.Hour, limitful.FixedWindow(), limitful.WithSynchronization(scope))
		for range 2 {
			done := submitWith(t.Context(), c, limitful.JobOptions{Deadline: time.Now().Add(time.Second)}, nothing)
			(<-scope.questions).grant()
			wantNil(t, settled(t, done))
		}
		c.Close(limitful.Drain)
	})
}

// A scope that fails altogether leaves the controller its own rate. It is asked
// once per start, not over and over.
func TestThroughputOnABrokenScopeKeepsItsOwnRate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		provider, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		var seen recorder
		c := newThroughput(t, 2, time.Second, limitful.FixedWindow(),
			limitful.WithSynchronization(provider.Scope("closed")), limitful.WithObserver(seen.observe))
		provider.Close()
		starts := &startsPerSecond{began: time.Now()}
		for range 6 {
			submit(t.Context(), c, starts.note)
		}
		c.Close(limitful.Drain)
		for second := range 3 {
			starts.want(t, second, 2)
		}
		failed := seen.of(limitful.Failed)
		if len(failed) < 6 || len(failed) > 10 || !errors.Is(failed[0].Err, limitful.ErrClosed) {
			t.Errorf("%d failures reported: %+v", len(failed), failed)
		}
	})
}

// SP-013: a shared rate needs the backend's own time.
func TestThroughputRefusesAWeakScope(t *testing.T) {
	_, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(),
		limitful.WithSynchronization(timelessScope{newManualScope()}))
	wantMentions(t, "without time", err, []string{"ThroughputController", "AuthoritativeTime"})
	loose, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(),
		limitful.WithSynchronization(looseScope{newManualScope()}))
	if err != nil {
		t.Fatal(err)
	}
	loose.Close(limitful.Drain)
}

type timelessScope struct{ *manualScope }

func (s timelessScope) Capabilities() limitful.Capabilities {
	has := s.manualScope.Capabilities()
	has.AuthoritativeTime = false
	return has
}

type looseScope struct{ *manualScope }

func (looseScope) Capabilities() limitful.Capabilities {
	return limitful.Capabilities{Mode: "loose", Loose: true, Membership: true, HealthAndDegradation: true}
}

// Random costs, work that is cancelled at any time and outages, on two and three
// instances: every job ends, and while the backend is there the whole rate holds.
func TestSharedRateUnderRandomUse(t *testing.T) {
	const limit, per = 5, time.Second
	for seed := range uint64(60) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 7))
			backend := newOutage(t, 2+int(seed%2))
			var mu sync.Mutex
			var history []spentCredits
			var controllers []*limitful.ThroughputController
			for _, scope := range backend.instances {
				controllers = append(controllers, newThroughput(t, limit, per, limitful.SlidingWindow(),
					limitful.WithMaxQueued(100), limitful.WithSynchronization(scope)))
			}
			var all sync.WaitGroup
			for range 60 {
				cost := 1 + random.IntN(3)
				patience := time.Duration(random.Int64N(int64(8 * per)))
				c := controllers[random.IntN(len(controllers))]
				all.Go(func() {
					ctx, cancel := context.WithTimeout(t.Context(), patience)
					defer cancel()
					err := c.DoWith(ctx, limitful.JobOptions{Cost: &cost}, func(context.Context) error {
						mu.Lock()
						defer mu.Unlock()
						history = append(history, spentCredits{time.Now(), cost})
						return nil
					})
					if err != nil && !errors.Is(err, limitful.ErrCancelled) {
						t.Errorf("seed %d: %v", seed, err)
					}
				})
				time.Sleep(time.Duration(random.Int64N(int64(per / 5))))
				if random.IntN(20) == 0 && seed%3 == 0 {
					backend.set(!backend.isDown())
				}
			}
			all.Wait()
			for _, c := range controllers {
				c.Close(limitful.Drain)
			}
			most := limit
			if seed%3 == 0 { // what an outage may add is bounded too
				most += 3 * len(backend.instances)
			}
			for i := range history {
				sum := 0
				for _, s := range history[i:] {
					if s.at.Sub(history[i].at) >= per {
						break
					}
					sum += s.cost
				}
				if sum > most {
					t.Fatalf("seed %d: %d credits within one period", seed, sum)
				}
			}
			if len(history) < 20 {
				t.Errorf("seed %d: only %d starts", seed, len(history))
			}
		})
	}
}

type spentCredits struct {
	at   time.Time
	cost int
}
