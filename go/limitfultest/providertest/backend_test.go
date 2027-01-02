package providertest_test

import (
	"context"
	"sync"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// backend is a shared store that can become unreachable.
type backend struct {
	clock     *limitfultest.ManualClock
	store     *limitful.InMemorySynchronization // keeps the store; not an instance
	instances []*instance
}

// instance is a provider on a backend, made only of what the module exports.
type instance struct {
	limitful.SynchronizationProvider // its membership and claims in the backend
	loose                            bool
	local                            *limitful.InMemorySynchronization
	events                           *limitful.EventSource

	mu   sync.Mutex
	down bool
	live int // when the outage began
	// counted is what the backend has to know about after an outage.
	counted map[countedKey]limitful.SynchronizationClaim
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
		loose:                   loose,
		local:                   inMemory(t, b.clock),
		events:                  limitful.NewEventSource("test", b.clock),
		counted:                 make(map[countedKey]limitful.SynchronizationClaim),
	}
	b.instances = append(b.instances, i)
	return i
}

func (b *backend) outage(t *testing.T, down bool) {
	t.Helper()
	for _, i := range b.instances {
		i.mu.Lock()
		i.down, i.live = down, i.members()
		if !down && !i.loose {
			for key, claim := range i.counted {
				if err := i.SynchronizationProvider.Scope(key.scope).(*limitful.InMemoryScope).Adopt(claim); err != nil {
					t.Error(err)
				}
			}
		}
		i.mu.Unlock()
		// An instance that comes and goes makes the local scopes notify.
		guest, err := i.local.Join()
		if err != nil {
			t.Fatal(err)
		}
		guest.Close()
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
	if i.down {
		return limitful.ProviderSnapshot{LiveInstances: i.live, LimitDivisor: i.live, Degraded: true}
	}
	s := limitful.ProviderSnapshot{LiveInstances: i.members(), LimitDivisor: 1}
	if i.loose {
		s.LimitDivisor = s.LiveInstances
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
	part := claim
	part.Divisor = now.LiveInstances
	var decision limitful.ClaimDecision
	var err error
	if s.owner.loose || now.Degraded {
		decision, err = s.local.Claim(ctx, part)
	} else if decision, err = s.SynchronizationScope.Claim(ctx, claim); decision.Granted != nil {
		err = s.local.Adopt(part)
	}
	if decision.Granted == nil || err != nil {
		return decision, err
	}
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	s.owner.counted[countedKey{s.Name(), claim.ID}] = claim
	return limitful.ClaimDecision{Granted: &limitful.GrantedClaim{Claim: claim}}, nil
}

func (s *scope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	if grant.Claim.Per == 0 {
		s.forget(grant)
	}
	_ = s.local.Release(ctx, grant)
	return s.SynchronizationScope.Release(ctx, grant)
}

func (s *scope) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	s.forget(grant)
	_ = s.local.Withdraw(ctx, grant)
	return s.SynchronizationScope.Withdraw(ctx, grant)
}

func (s *scope) forget(grant limitful.GrantedClaim) {
	s.owner.mu.Lock()
	defer s.owner.mu.Unlock()
	delete(s.owner.counted, countedKey{s.Name(), grant.Claim.ID})
}

func (s *scope) Notify(changed func()) func() {
	stopRemote, stopLocal := s.SynchronizationScope.Notify(changed), s.local.Notify(changed)
	return func() { stopRemote(); stopLocal() }
}
