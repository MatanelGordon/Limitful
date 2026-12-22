package limitful

import (
	"context"
	"time"
)

// Capabilities describes a provider (synchronization-provider.md).
type Capabilities struct {
	Mode                        string
	Membership                  bool
	HealthAndDegradation        bool
	AtomicConcurrencyClaim      bool
	AtomicGroupedClaim          bool
	AtomicThroughputReservation bool
	Leases                      bool
	IdempotentIdentities        bool
	AuthoritativeTime           bool
	ConfigurationEpoch          bool
}

// SynchronizationClaim is what controllers ask a scope for.
type SynchronizationClaim struct {
	ID                string
	InstanceID        string
	Group             string
	Limit             int
	GlobalConcurrency int
	Cost              int
	Per               time.Duration
	Strategy          ThroughputStrategy
	Epoch             uint64
}

// GrantedClaim is a successful claim.
type GrantedClaim struct {
	ID        string
	ExpiresAt time.Time
}

// ClaimDecision is either a grant or a denial with RetryAt.
type ClaimDecision struct {
	Granted *GrantedClaim
	RetryAt time.Time
}

// SynchronizationScope is one named budget domain.
type SynchronizationScope interface {
	Name() string
	Capabilities() Capabilities
	Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error)
	Release(ctx context.Context, grant GrantedClaim) error
}

// SynchronizationProvider is owned by the application.
type SynchronizationProvider interface {
	Scope(name string) SynchronizationScope
	Capabilities() Capabilities
	Snapshot() ProviderSnapshot
	Subscribe(buffer int) *Subscription
	Close()
	Done() <-chan struct{}
}

// InMemorySynchronization is an explicit local provider.
type InMemorySynchronization struct{}

func NewInMemorySynchronization(options ...SynchronizationOption) (*InMemorySynchronization, error) {
	panic("unimplemented")
}

func (p *InMemorySynchronization) Scope(name string) SynchronizationScope { panic("unimplemented") }
func (p *InMemorySynchronization) Capabilities() Capabilities             { panic("unimplemented") }
func (p *InMemorySynchronization) Snapshot() ProviderSnapshot             { panic("unimplemented") }
func (p *InMemorySynchronization) Subscribe(buffer int) *Subscription     { panic("unimplemented") }
func (p *InMemorySynchronization) Close()                                 { panic("unimplemented") }
func (p *InMemorySynchronization) Done() <-chan struct{}                  { panic("unimplemented") }

var _ SynchronizationProvider = (*InMemorySynchronization)(nil)
