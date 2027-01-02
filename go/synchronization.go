package limitful

import (
	"context"
	"time"
)

// Capabilities states what a synchronizer guarantees. A utility refuses, at
// construction, a synchronizer that lacks a capability it needs. Declare only
// what always holds: support under some conditions is no support.
type Capabilities struct {
	// Mode names the implementation for diagnostics, such as "in-memory".
	Mode string
	// Loose says that every instance enforces its own part of a limit, so the
	// sum is exceeded briefly when instances come or go. A loose synchronizer
	// needs only Membership and HealthAndDegradation.
	Loose bool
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
//
// There are three kinds. Without Per it is a concurrency claim, which holds
// one slot of Limit, and one of GlobalConcurrency if that is set. With Per it
// is a rate claim, which spends Cost credits. A rate claim that also has a
// GlobalConcurrency does both in one step: it spends credits and holds a slot.
type SynchronizationClaim struct {
	// ID identifies one request for permission. It is unique within the process
	// that makes it, so a provider qualifies it with the identity of its
	// instance. Repeating a request returns the original decision and takes
	// nothing more. Asking again after a denial is a new request with a new ID.
	ID string
	// Group is the group's name, or empty for an ungrouped controller. Limit
	// applies to one group.
	Group string
	// Limit is the concurrency limit, or the credits per Per for a rate.
	Limit int
	// GlobalConcurrency is the ceiling across groups, or zero for none.
	GlobalConcurrency int
	// Cost is the number of credits a rate claim spends. It is one for a
	// concurrency claim.
	Cost int
	// Per is the rate's period, or zero for a concurrency claim.
	Per time.Duration
	// Strategy is the rate's strategy, set only together with Per.
	Strategy ThroughputStrategy
	// Epoch is the version of the configuration behind the claim. A claim older
	// than the newest epoch seen for its group never gets more than the newest
	// configuration allows, at least while some utility is registered with the
	// scope's Notify. Claims of one epoch have the same configuration. If they do
	// not, none gets more than its own allows, and it may get less.
	Epoch uint64
	// Divisor divides every limit of the claim. Zero means one. Utilities leave
	// it alone: it is how a provider asks an [InMemoryScope] to enforce one
	// instance's part of a limit.
	Divisor int
}

// GrantedClaim is a successful claim. It has no expiry: the provider keeps the
// claim alive, whatever its backend needs for that, until it is released or
// the provider is closed.
type GrantedClaim struct {
	// Claim is the request that was granted.
	Claim SynchronizationClaim
}

// ClaimDecision answers a claim. A nil Granted is a denial.
type ClaimDecision struct {
	Granted *GrantedClaim
	// RetryAfter is how long after a denial to ask again. It is a duration on
	// the backend's clock, because instants of two machines cannot be compared.
	//
	// Zero is a promise: the scope calls the functions registered with Notify
	// as soon as the claim could succeed. A scope that may not learn of that,
	// for example because another process frees the capacity, returns a short
	// time instead. A notification ends the wait early in both cases.
	RetryAfter time.Duration
}

// SynchronizationScope is one named budget shared by every instance that uses
// the same name.
//
// A lost backend is the scope's business and not the caller's. While it cannot
// be reached, within a bounded time for each call, Claim itself decides with
// this instance's finite part of the limit: the limit divided by the number of
// instances last known. That part never grows before the backend is back and
// its state is reconciled. An instance that starts during the outage knows no
// number; it uses the provider's own default limit, and without one the
// claim's whole limit.
type SynchronizationScope interface {
	Name() string
	Capabilities() Capabilities
	// Snapshot returns the health behind the scope's decisions now.
	Snapshot() ProviderSnapshot
	// Claim asks for permission to start one job, without waiting for capacity.
	//
	// An error is never a denial and never an outage. It means that ctx has
	// ended, that the provider is closed ([ErrClosed]), or that the claim is one
	// the scope can never grant ([ErrInvalidConfig]). The caller holds nothing
	// after an error: if the backend may have granted the claim, the provider
	// gives it back.
	Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error)
	// Release gives back the slot of a job that has ended. Spent credits stay
	// spent. Releasing twice, or a claim that is not held, is harmless. After an
	// error the provider keeps trying by itself.
	Release(ctx context.Context, grant GrantedClaim) error
	// Withdraw gives back everything a claim took, credits included, because
	// its job never started. It is otherwise like Release.
	Withdraw(ctx context.Context, grant GrantedClaim) error
	// Notify calls changed whenever a denied claim may succeed now or Snapshot
	// has changed: a claim was given back, this instance's part of a limit grew,
	// or the health changed. Calls come from any goroutine, also during a call
	// to Claim, Release or Withdraw, and never under a lock of the provider. They
	// may be spurious. The returned function ends them, except for one already
	// under way; calling it again does nothing.
	Notify(changed func()) (stop func())
}

// ProviderSnapshot is the health of a synchronizer at one instant.
type ProviderSnapshot struct {
	// LiveInstances is the last known number of live instances, or zero before
	// it was ever known. It does not change during an outage.
	LiveInstances int
	// LimitDivisor is the number by which this instance divides every limit
	// now. It is one while each claim is checked against the whole limit.
	LimitDivisor int
	// Degraded reports that the backend is unreachable and limits are local.
	Degraded bool
	// Reconciling reports that recovery is in progress. Limits are still local.
	Reconciling bool
}

// SynchronizationProvider hands out scopes and reports the health of the
// backend behind them. The application owns and closes it, after the
// controllers that use its scopes.
type SynchronizationProvider interface {
	// Scope returns the budget with this name. Equal names share one budget. An
	// empty name is refused where the scope is used.
	Scope(name string) SynchronizationScope
	Capabilities() Capabilities
	Snapshot() ProviderSnapshot
	// Subscribe returns a stream of [Degraded], [Reconciling] and [Recovered]
	// events, and of [Failed] ones for errors that no caller receives. An
	// [EventSource] implements it.
	Subscribe(buffer int) *Subscription
	// Close gives back every claim this instance still holds, leaves the
	// membership and returns when that is done or has failed for good.
	Close()
	// Done returns a channel that is closed when Close has finished.
	Done() <-chan struct{}
}
