package limitful_test

import (
	"context"
	"math/rand/v2"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// fleet is a service with several replicas that share one limit through a
// backend. The backend answers late and can be lost.
type fleet struct {
	t        *testing.T
	limit    int
	replicas []*replica
	running  meter

	mu      sync.Mutex // also makes an outage begin and end at one instant
	random  *rand.Rand
	down    bool
	outages int
}

// replica is one instance: a controller and the scope it was given. The scope
// behaves like that of a provider with a remote backend.
type replica struct {
	limitful.SynchronizationScope // in the backend
	fleet                         *fleet
	remote, local                 *limitful.InMemorySynchronization
	part                          *limitful.InMemoryScope // what it enforces during an outage
	controller                    *limitful.RateController
	trials                        []*trial

	// Guarded by the fleet's lock.
	held    map[string]limitful.SynchronizationClaim
	changed func() // or nil
}

func newFleet(t *testing.T, random *rand.Rand) *fleet {
	f := &fleet{t: t, limit: 1 + random.IntN(6), random: random}
	backend, err := limitful.NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 1 + random.IntN(4) {
		r := &replica{fleet: f, remote: backend, held: map[string]limitful.SynchronizationClaim{}}
		if i > 0 {
			if r.remote, err = backend.Join(); err != nil {
				t.Fatal(err)
			}
		}
		if r.local, err = limitful.NewInMemorySynchronization(); err != nil {
			t.Fatal(err)
		}
		r.SynchronizationScope = r.remote.Scope("orders")
		r.part = r.local.Scope("orders").(*limitful.InMemoryScope)
		f.replicas = append(f.replicas, r)
		options := []limitful.RateOption{
			limitful.WithSynchronization(r), limitful.WithObserver(r.observe), limitful.WithMaxQueued(1 + random.IntN(6)),
		}
		if random.IntN(2) == 0 {
			options = append(options, limitful.WithQueueWaitTimeout(time.Duration(1+random.IntN(20))*time.Millisecond))
		}
		if random.IntN(2) == 0 {
			options = append(options, limitful.WithExecutionTimeout(time.Duration(1+random.IntN(20))*time.Millisecond))
		}
		if random.IntN(2) == 0 {
			options = append(options, limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1+random.IntN(4)))
		}
		if random.IntN(3) == 0 {
			options = append(options, limitful.WithGracefulShutdownPeriod(time.Duration(1+random.IntN(20))*time.Millisecond))
		}
		r.controller = newRate(t, f.limit, options...)
	}
	return f
}

func (f *fleet) roll(n int) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.random.IntN(n)
}

// delay lets the network take some time.
func (f *fleet) delay() { time.Sleep(time.Duration(f.roll(3)) * time.Millisecond) }

func (r *replica) Snapshot() limitful.ProviderSnapshot {
	r.fleet.mu.Lock()
	defer r.fleet.mu.Unlock()
	if r.fleet.down {
		n := len(r.fleet.replicas)
		return limitful.ProviderSnapshot{LiveInstances: n, LimitDivisor: n, Degraded: true}
	}
	return r.SynchronizationScope.Snapshot()
}

func (r *replica) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	r.fleet.delay()
	decision, err := r.decide(ctx, claim)
	r.fleet.delay()
	// A provider may notice that nobody waits any more, or answer all the same.
	if r.fleet.roll(2) == 0 && ctx.Err() != nil {
		if decision.Granted != nil {
			r.give(ctx, *decision.Granted, limitful.SynchronizationScope.Withdraw)
		}
		return limitful.ClaimDecision{}, ctx.Err()
	}
	return decision, err
}

func (r *replica) decide(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	ctx = context.WithoutCancel(ctx)
	f := r.fleet
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		decision, err := r.part.ClaimPart(ctx, claim, len(f.replicas))
		if decision.Granted != nil {
			r.held[claim.ID] = claim
		}
		return decision, err
	}
	decision, err := r.SynchronizationScope.Claim(ctx, claim)
	if decision.Granted != nil {
		r.held[claim.ID] = claim
		err = r.part.Adopt(claim, len(f.replicas))
	}
	return decision, err
}

func (r *replica) give(ctx context.Context, grant limitful.GrantedClaim, back func(limitful.SynchronizationScope, context.Context, limitful.GrantedClaim) error) {
	r.fleet.mu.Lock()
	if _, held := r.held[grant.Claim.ID]; !held {
		r.fleet.t.Errorf("%s is given back but not held", grant.Claim.ID)
	}
	delete(r.held, grant.Claim.ID)
	r.fleet.mu.Unlock()
	for _, scope := range []limitful.SynchronizationScope{r.part, r.SynchronizationScope} {
		if err := back(scope, context.WithoutCancel(ctx), grant); err != nil {
			r.fleet.t.Error(err)
		}
	}
}

func (r *replica) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	r.fleet.delay()
	r.give(ctx, grant, limitful.SynchronizationScope.Release)
	return nil
}

func (r *replica) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	r.fleet.delay()
	r.give(ctx, grant, limitful.SynchronizationScope.Withdraw)
	return nil
}

func (r *replica) Notify(changed func()) func() {
	stopRemote, stopLocal := r.SynchronizationScope.Notify(changed), r.part.Notify(changed)
	r.fleet.mu.Lock()
	defer r.fleet.mu.Unlock()
	r.changed = changed
	return func() {
		stopRemote()
		stopLocal()
		r.fleet.mu.Lock()
		defer r.fleet.mu.Unlock()
		r.changed = nil
	}
}

// toggle loses the backend or brings it back. What was granted without it is
// counted again before it grants anything.
func (f *fleet) toggle() {
	f.mu.Lock()
	f.down = !f.down
	var watchers []func()
	for _, r := range f.replicas {
		if r.changed != nil {
			watchers = append(watchers, r.changed)
		}
		if f.down {
			continue
		}
		for _, claim := range r.held {
			if err := r.SynchronizationScope.(*limitful.InMemoryScope).Adopt(claim, 1); err != nil {
				f.t.Error(err)
			}
		}
	}
	if f.down {
		f.outages++
	}
	f.mu.Unlock()
	for _, changed := range watchers {
		changed()
	}
}

func (r *replica) observe(e limitful.Event) {
	if e.Kind == limitful.Failed && e.Reason == "synchronization" {
		r.fleet.t.Errorf("the scope never failed: %v", e.Err)
	}
	if e.Kind == limitful.ItemComplete {
		i, _ := strconv.Atoi(e.JobID)
		r.fleet.mu.Lock()
		defer r.fleet.mu.Unlock()
		r.trials[i].announced.Add(1)
	}
}

func (r *replica) submit(job limitful.JobOptions, work time.Duration, stubborn bool) {
	ctx, cancel := context.WithCancel(context.Background())
	tr := &trial{cancel: cancel}
	r.fleet.mu.Lock()
	job.ID = strconv.Itoa(len(r.trials))
	r.trials = append(r.trials, tr)
	r.fleet.mu.Unlock()
	go func() {
		tr.err = r.controller.DoWith(ctx, job, func(ctx context.Context) error {
			tr.ran.Add(1)
			r.fleet.running.during(func() {
				select {
				case <-time.After(work):
				case <-ctx.Done():
					if stubborn {
						time.Sleep(work)
					}
				}
			})
			return nil
		})
		tr.returned.Add(1)
	}()
}

// check verifies everything that must hold once all controllers are closed.
func (f *fleet) check() {
	replicas := len(f.replicas)
	most := f.limit
	if f.outages > 0 {
		// What ran when the backend was lost, and then a part for each replica.
		most += replicas * max(f.limit/replicas, 1)
	}
	if running, peak, _ := f.running.read(); running != 0 || peak > most {
		f.t.Errorf("%d still running, peak %d of %d", running, peak, most)
	}
	for _, r := range f.replicas {
		if len(r.held) != 0 {
			f.t.Errorf("claims are left behind: %v", r.held)
		}
		if s := r.controller.Snapshot().QueueSnapshot; s != (limitful.QueueSnapshot{}) {
			f.t.Errorf("after Close: %+v", s)
		}
		for id, tr := range r.trials {
			tr.cancel()
			if tr.returned.Load() != 1 || tr.announced.Load() != 1 || tr.ran.Load() != callsFor(tr.err) {
				f.t.Errorf("%d: %d outcomes, %d announcements, %d runs, %v",
					id, tr.returned.Load(), tr.announced.Load(), tr.ran.Load(), tr.err)
			}
		}
		// Whatever the controllers held is free again.
		for range f.limit {
			mustClaim(f.t, r.part, slotClaim(f.limit))
		}
	}
	for range f.limit {
		mustClaim(f.t, f.replicas[0].SynchronizationScope, slotClaim(f.limit))
	}
	for _, r := range f.replicas {
		r.local.Close()
		r.remote.Close()
	}
}

// INV-2, INV-3, INV-4, LC-007: whatever jobs, cancellations, outages
// and shutdowns do in whatever order, the replicas together keep the limit,
// every job settles exactly once, a drain ends, and no claim is left behind.
func TestFleetKeepsItsInvariants(t *testing.T) {
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 12))
			f := newFleet(t, rand.New(rand.NewPCG(seed, 21)))
			withOutages := random.IntN(2) == 0
			for range 20 + random.IntN(100) {
				r := f.replicas[random.IntN(len(f.replicas))]
				switch op := random.IntN(20); {
				case op < 12:
					job := limitful.JobOptions{Priority: random.IntN(11) - 5}
					if random.IntN(4) == 0 {
						job.Deadline = time.Now().Add(time.Duration(random.IntN(20)) * time.Millisecond)
					}
					r.submit(job, time.Duration(random.IntN(12))*time.Millisecond, random.IntN(4) == 0)
				case op < 15 && len(r.trials) > 0:
					r.trials[random.IntN(len(r.trials))].cancel()
				case op < 18:
					time.Sleep(time.Duration(random.IntN(6)) * time.Millisecond)
				case op == 18 && withOutages:
					f.toggle()
				case op == 19 && random.IntN(8) == 0:
					go r.controller.Close(limitful.ShutdownMode(random.IntN(2)))
				}
				if random.IntN(2) == 0 {
					synctest.Wait()
				}
			}
			for _, r := range f.replicas {
				go r.controller.Close(limitful.ShutdownMode(random.IntN(2)))
			}
			for _, r := range f.replicas {
				select {
				case <-r.controller.Done():
				case <-time.After(time.Hour):
					t.Fatalf("seed %d: the shutdown never ends: %+v", seed, r.controller.Snapshot().QueueSnapshot)
				}
			}
			synctest.Wait()
			f.check()
		})
		if t.Failed() {
			t.Fatalf("with seed %d", seed)
		}
	}
}
