package limitful

import (
	"context"
	"time"
)

// Capabilities describes a provider (synchronization-provider.md).
type Capabilities struct {
	Mode                        string
	Loose                       bool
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
	Group             string
	Limit             int
	GlobalConcurrency int
	Cost              int
	Per               time.Duration
	Strategy          ThroughputStrategy
	Epoch             uint64
	Divisor           int
}

func (c SynchronizationClaim) Validate() error { panic("unimplemented") }

// GrantedClaim is a successful claim.
type GrantedClaim struct {
	Claim SynchronizationClaim
}

// ClaimDecision is either a grant or a denial with RetryAfter.
type ClaimDecision struct {
	Granted    *GrantedClaim
	RetryAfter time.Duration
}

// SynchronizationScope is one named budget domain.
type SynchronizationScope interface {
	Name() string
	Capabilities() Capabilities
	Snapshot() ProviderSnapshot
	Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error)
	Release(ctx context.Context, grant GrantedClaim) error
	Withdraw(ctx context.Context, grant GrantedClaim) error
	Notify(changed func()) (stop func())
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

// Join returns the provider of one more instance with the same limits.
func (p *InMemorySynchronization) Join(options ...SynchronizationOption) (*InMemorySynchronization, error) {
	panic("unimplemented")
}

func (p *InMemorySynchronization) Scope(name string) SynchronizationScope { panic("unimplemented") }
func (p *InMemorySynchronization) Capabilities() Capabilities             { panic("unimplemented") }
func (p *InMemorySynchronization) Snapshot() ProviderSnapshot             { panic("unimplemented") }
func (p *InMemorySynchronization) Subscribe(buffer int) *Subscription     { panic("unimplemented") }
func (p *InMemorySynchronization) Close()                                 { panic("unimplemented") }
func (p *InMemorySynchronization) Done() <-chan struct{}                  { panic("unimplemented") }

var _ SynchronizationProvider = (*InMemorySynchronization)(nil)

// InMemoryScope is one named budget of an InMemorySynchronization.
type InMemoryScope struct{}

func (s *InMemoryScope) Name() string               { panic("unimplemented") }
func (s *InMemoryScope) Capabilities() Capabilities { panic("unimplemented") }
func (s *InMemoryScope) Snapshot() ProviderSnapshot { panic("unimplemented") }
func (s *InMemoryScope) Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error) {
	panic("unimplemented")
}
func (s *InMemoryScope) Release(ctx context.Context, grant GrantedClaim) error {
	panic("unimplemented")
}
func (s *InMemoryScope) Withdraw(ctx context.Context, grant GrantedClaim) error {
	panic("unimplemented")
}
func (s *InMemoryScope) Notify(changed func()) (stop func())    { panic("unimplemented") }
func (s *InMemoryScope) Adopt(claim SynchronizationClaim) error { panic("unimplemented") }

var _ SynchronizationScope = (*InMemoryScope)(nil)

// EventSource delivers the events of a provider written outside this package.
type EventSource struct{}

func NewEventSource(id string, clock Clock) *EventSource  { panic("unimplemented") }
func (s *EventSource) Subscribe(buffer int) *Subscription { panic("unimplemented") }
func (s *EventSource) Emit(e Event)                       { panic("unimplemented") }
func (s *EventSource) Close()                             { panic("unimplemented") }
