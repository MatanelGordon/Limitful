package providertest_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// backend is a shared store that can become unreachable.
type backend struct {
	clock     *limitfultest.ManualClock
	store     *limitful.InMemorySynchronization // keeps the store; not an instance
	down      bool
	instances []*instance
	calls     atomic.Int64 // about single claims
	// settle, if set, lets work go on after each instance is back, so that the
	// first one asks before anybody else could have done anything more.
	settle func()
}

// instance is a provider on a backend, made only of what the module exports.
type instance struct {
	limitful.SynchronizationProvider // its membership and claims in the backend
	backend                          *backend
	loose                            bool
	local                            *limitful.InMemorySynchronization
	events                           *limitful.EventSource

	mu     sync.Mutex
	health limitful.ProviderSnapshot // during an outage
	// counted is what the backend has to know about after an outage.
	counted  map[countedKey]limitful.SynchronizationClaim
	watchers map[*func()]struct{}
}

type countedKey struct{ scope, id string }

func (b *backend) open(t *testing.T, loose bool) *instance {
	t.Helper()
	remote, err := b.store.Join()
	if err != nil {
		t.Fatal(err)
	}
	i := &instance{
		SynchronizationProvider: remote,
		backend:                 b,
		loose:                   loose,
		local:                   inMemory(t, b.clock),
		events:                  limitful.NewEventSource("test", b.clock),
		// Without a backend it does not know about any instance.
		health:   limitful.ProviderSnapshot{LimitDivisor: 1, Degraded: b.down},
		counted:  make(map[countedKey]limitful.SynchronizationClaim),
		watchers: make(map[*func()]struct{}),
	}
	b.instances = append(b.instances, i)
	return i
}

func (b *backend) outage(t *testing.T, down bool) {
	t.Helper()
	b.down = down
	if down {
		for _, i := range b.instances {
			live := i.members()
			i.become(limitful.ProviderSnapshot{LiveInstances: live, LimitDivisor: live, Degraded: true}, limitful.Degraded)
		}
		return
	}
	// Every instance reports what it runs before any of them asks the backend
	// again, or it would grant what another one already runs.
	for _, i := range b.instances {
		health := i.Snapshot()
		health.Reconciling = true
		i.become(health, limitful.Reconciling)
		i.reconcile(t)
	}
	for _, i := range b.instances {
		i.become(limitful.ProviderSnapshot{}, limitful.Recovered)
		if b.settle != nil {
			b.settle()
		}
	}
}

// reconcile tells an accurate instance's backend what started without it.
func (i *instance) reconcile(t *testing.T) {
	t.Helper()
	i.mu.Lock()
	defer i.mu.Unlock()
	for key, claim := range i.counted {
		if err := i.SynchronizationProvider.Scope(key.scope).(*limitful.InMemoryScope).Adopt(claim, 1); err != nil {
			t.Error(err)
		}
	}
}

// become changes the health and tells everybody.
func (i *instance) become(health limitful.ProviderSnapshot, kind limitful.EventKind) {
	i.mu.Lock()
	i.health = health
	watchers := make([]*func(), 0, len(i.watchers))
	for w := range i.watchers {
		watchers = append(watchers, w)
	}
	i.mu.Unlock()
	i.events.Emit(limitful.Event{Kind: kind, Current: max(health.LimitDivisor, 1)})
	for _, w := range watchers {
		(*w)()
	}
}

// members counts the instances, without the keeper of the store.
func (i *instance) members() int { return i.SynchronizationProvider.Snapshot().LiveInstances - 1 }

func (i *instance) Capabilities() limitful.Capabilities {
	if i.loose {
		return limitful.Capabilities{Mode: "loose", Loose: true, Membership: true, HealthAndDegradation: true}
	}
	has := i.SynchronizationProvider.Capabilities()
	has.Mode = "accurate"
	return has
}

func (i *instance) Subscribe(buffer int) *limitful.Subscription { return i.events.Subscribe(buffer) }

func (i *instance) Close() {
	i.SynchronizationProvider.Close()
	i.local.Close()
	i.events.Close()
}

func (i *instance) Snapshot() limitful.ProviderSnapshot {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.health.Degraded {
		return i.health
	}
	s := limitful.ProviderSnapshot{LiveInstances: i.members(), LimitDivisor: 1}
	if i.loose {
		s.LimitDivisor = max(s.LiveInstances, 1)
	}
	return s
}

func (i *instance) Scope(name string) limitful.SynchronizationScope {
	return &scope{
		SynchronizationScope: i.SynchronizationProvider.Scope(name),
		owner:                i,
		local:                i.local.Scope(name).(*limitful.InMemoryScope),
	}
}

type scope struct {
	limitful.SynchronizationScope // in the backend
	owner                         *instance
	local                         *limitful.InMemoryScope
}

func (s *scope) Capabilities() limitful.Capabilities { return s.owner.Capabilities() }
func (s *scope) Snapshot() limitful.ProviderSnapshot { return s.owner.Snapshot() }

func (s *scope) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	now := s.Snapshot()
	if s.owner.loose {
		return s.local.ClaimPart(ctx, claim, now.LimitDivisor)
	}
	var decision limitful.ClaimDecision
	var err error
	if now.Degraded {
		decision, err = s.local.ClaimPart(ctx, claim, now.LimitDivisor)
	} else {
		s.owner.backend.calls.Add(1)
		if decision, err = s.SynchronizationScope.Claim(ctx, claim); decision.Granted != nil {
			err = s.local.Adopt(claim, max(now.LiveInstances, 1))
		}
	}
	if decision.Granted == nil || err != nil {
		return decision, err
	}
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	s.owner.counted[countedKey{s.Name(), claim.ID}] = claim
	return decision, nil
}

func (s *scope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	if grant.Claim.Per == 0 {
		s.forget(grant)
	}
	return s.giveBack(ctx, grant, limitful.SynchronizationScope.Release)
}

func (s *scope) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	s.forget(grant)
	return s.giveBack(ctx, grant, limitful.SynchronizationScope.Withdraw)
}

func (s *scope) giveBack(
	ctx context.Context, grant limitful.GrantedClaim,
	back func(limitful.SynchronizationScope, context.Context, limitful.GrantedClaim) error,
) error {
	if err := back(s.local, ctx, grant); err != nil || s.owner.loose {
		return err
	}
	s.owner.backend.calls.Add(1)
	return back(s.SynchronizationScope, ctx, grant)
}

func (s *scope) forget(grant limitful.GrantedClaim) {
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	delete(s.owner.counted, countedKey{s.Name(), grant.Claim.ID})
}

// Notify hears of the backend's claims and members, of the local ones, and of
// the health.
func (s *scope) Notify(changed func()) func() {
	stopRemote, stopLocal := s.SynchronizationScope.Notify(changed), s.local.Notify(changed)
	i := s.owner
	i.mu.Lock()
	defer i.mu.Unlock()
	i.watchers[&changed] = struct{}{}
	return func() {
		stopRemote()
		stopLocal()
		i.mu.Lock()
		defer i.mu.Unlock()
		delete(i.watchers, &changed)
	}
}
