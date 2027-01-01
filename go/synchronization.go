package limitful

import (
	"context"
	"time"
)

// Capabilities states what a synchronizer guarantees. A utility refuses, at
// construction, a synchronizer that lacks a capability it needs.
type Capabilities struct {
	// Mode names the implementation for diagnostics, such as "in-memory".
	Mode string
	// Membership reports live instances. HealthAndDegradation reports outages.
	Membership, HealthAndDegradation bool
	// AtomicConcurrencyClaim, AtomicGroupedClaim and
	// AtomicThroughputReservation check and commit one claim indivisibly.
	AtomicConcurrencyClaim, AtomicGroupedClaim, AtomicThroughputReservation bool
	// Leases expire without their owner. IdempotentIdentities make a repeated
	// claim or release harmless.
	Leases, IdempotentIdentities bool
	// AuthoritativeTime comes from the backend. ConfigurationEpoch versions
	// shared configuration.
	AuthoritativeTime, ConfigurationEpoch bool
}

// SynchronizationClaim asks a scope whether one job may start. It carries the
// limits and identities only, never the job's input.
type SynchronizationClaim struct {
	// ID identifies the claim. Repeating a claim with the same ID returns the
	// original decision.
	ID string
	// InstanceID identifies the claiming process. A scope may leave it to its
	// provider when empty.
	InstanceID string
	// Group is the group's name, or empty for an ungrouped controller.
	Group string
	// Limit is the concurrency limit, or the credits per Per for a rate.
	Limit int
	// GlobalConcurrency is the ceiling across groups, or zero for none.
	GlobalConcurrency int
	// Cost is the number of credits or slots claimed.
	Cost int
	// Per is the rate's period, or zero for a concurrency claim.
	Per time.Duration
	// Strategy is the rate's strategy, set only together with Per.
	Strategy ThroughputStrategy
	// Epoch is the version of the configuration behind the claim.
	Epoch uint64
}

// GrantedClaim is a successful claim. Concurrency claims are released when the
// job ends.
type GrantedClaim struct {
	ID string
	// ExpiresAt is when the claim lapses by itself, in the backend's time, or
	// the zero time.
	ExpiresAt time.Time
}

// ClaimDecision answers a claim. A nil Granted is a denial.
type ClaimDecision struct {
	Granted *GrantedClaim
	// RetryAt is the earliest time a denied claim can succeed, or the zero time
	// when that depends on another job finishing.
	RetryAt time.Time
}

// SynchronizationScope is one named budget shared by every instance that uses
// the same name.
type SynchronizationScope interface {
	Name() string
	Capabilities() Capabilities
	// Claim asks for permission to start one job. An error means the decision
	// is unknown, never that the claim was denied.
	Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error)
	// Release gives a granted claim back. Releasing twice is harmless.
	Release(ctx context.Context, grant GrantedClaim) error
}

// ProviderSnapshot is the health of a synchronizer at one instant.
type ProviderSnapshot struct {
	// LiveInstances is the last known number of live instances.
	LiveInstances int
	// LocalShare is the number of instances this process divides limits by.
	LocalShare int
	// Degraded reports that the backend is unreachable and limits are local.
	Degraded bool
	// Reconciling reports that recovery is in progress.
	Reconciling bool
}

// SynchronizationProvider hands out scopes and reports the health of the
// backend behind them. The application owns and closes it, after the
// controllers that use its scopes.
type SynchronizationProvider interface {
	Scope(name string) SynchronizationScope
	Capabilities() Capabilities
	Snapshot() ProviderSnapshot
	Subscribe(buffer int) *Subscription
	Close()
	Done() <-chan struct{}
}
