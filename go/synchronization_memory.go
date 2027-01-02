package limitful

import (
	"context"
	"sync"
	"time"
)

// firstSweep is how many scopes, or groups of one scope, may exist before unused
// ones are looked for.
const firstSweep = 64

// InMemorySynchronization shares limits by name inside one process. It is a
// rehearsal of a shared backend, and the part that providers build on to
// enforce one instance's part of a limit. It coordinates nothing between
// processes. A single controller does not need it.
//
// Controllers that use the same scope of it share that scope's limits. To
// rehearse several replicas, let further instances [InMemorySynchronization.Join].
type InMemorySynchronization struct {
	shared *sharedStore
	events *EventSource
	done   chan struct{}
	closed bool // guarded by the lock of shared
}

var _ SynchronizationProvider = (*InMemorySynchronization)(nil)

// sharedStore is what the instances have in common. One lock makes every claim
// indivisible.
type sharedStore struct {
	clock Clock

	mu      sync.Mutex
	members map[*InMemorySynchronization]struct{}
	scopes  map[string]*sharedScope
	sweepAt int
}

// NewInMemorySynchronization returns a provider with one live instance. The
// only option is [WithClock]; the limits go by that clock too.
//
// The error matches [ErrInvalidConfig] when an option has an invalid value.
func NewInMemorySynchronization(options ...SynchronizationOption) (*InMemorySynchronization, error) {
	c, err := resolve(options, SynchronizationOption.synchronizationOption)
	if err != nil {
		return nil, err
	}
	shared := &sharedStore{
		clock:   c.clock,
		members: make(map[*InMemorySynchronization]struct{}),
		scopes:  make(map[string]*sharedScope),
		sweepAt: firstSweep,
	}
	return shared.join(), nil
}

// join adds an instance. The lock is held unless nobody else has the store yet.
func (s *sharedStore) join() *InMemorySynchronization {
	p := &InMemorySynchronization{
		shared: s,
		events: NewEventSource(nextID("in-memory"), s.clock),
		done:   make(chan struct{}),
	}
	s.members[p] = struct{}{}
	return p
}

// Join returns the provider of one more instance with the same limits, as a
// second replica would have. It is live until it is closed, by itself.
//
// The error matches [ErrClosed] when this provider is closed.
func (p *InMemorySynchronization) Join() (*InMemorySynchronization, error) {
	s := p.shared
	s.mu.Lock()
	if p.closed {
		s.mu.Unlock()
		return nil, &Error{Kind: ErrClosed}
	}
	joined := s.join()
	changed := s.everyWatcher()
	s.mu.Unlock()
	callAll(changed)
	return joined, nil
}

// Scope returns the budget with this name, an [*InMemoryScope].
func (p *InMemorySynchronization) Scope(name string) SynchronizationScope {
	return &InMemoryScope{provider: p, name: name}
}

// Capabilities declares everything. One lock and one clock are behind all
// claims, and no claim outlives its owner, because both are in one process.
func (p *InMemorySynchronization) Capabilities() Capabilities {
	return Capabilities{
		Mode:       "in-memory",
		Membership: true, HealthAndDegradation: true,
		AtomicConcurrencyClaim: true, AtomicGroupedClaim: true, AtomicThroughputReservation: true,
		Leases: true, IdempotentIdentities: true,
		AuthoritativeTime: true, ConfigurationEpoch: true,
	}
}

// Snapshot returns the number of live instances. Limits are never divided:
// every claim is checked against the whole limit. There is no backend to lose,
// so it is never degraded.
func (p *InMemorySynchronization) Snapshot() ProviderSnapshot {
	p.shared.mu.Lock()
	defer p.shared.mu.Unlock()
	return ProviderSnapshot{LiveInstances: len(p.shared.members), LimitDivisor: 1}
}

// Subscribe returns a stream that ends with Close. There is no backend to
// lose, so nothing is ever sent on it.
func (p *InMemorySynchronization) Subscribe(buffer int) *Subscription {
	return p.events.Subscribe(buffer)
}

// Close gives back the claims of this instance and ends its membership. Close
// the controllers that use it first. Calling it again does nothing.
func (p *InMemorySynchronization) Close() {
	s := p.shared
	s.mu.Lock()
	if p.closed {
		s.mu.Unlock()
		<-p.done
		return
	}
	p.closed = true
	delete(s.members, p)
	for _, scope := range s.scopes {
		scope.evict(p)
	}
	changed := s.everyWatcher()
	s.mu.Unlock()
	// Before the watchers, because one of them may call Close.
	close(p.done)
	defer p.events.Close()
	callAll(changed)
}

// Done returns a channel that is closed when [InMemorySynchronization.Close]
// has given everything back.
func (p *InMemorySynchronization) Done() <-chan struct{} { return p.done }

// scope returns the state behind a name, creating it if needed. The lock is
// held.
func (s *sharedStore) scope(name string) *sharedScope {
	if scope := s.scopes[name]; scope != nil {
		return scope
	}
	if len(s.scopes) >= s.sweepAt {
		now := s.clock.Now()
		for other, scope := range s.scopes {
			if scope.idle(now) {
				delete(s.scopes, other)
			}
		}
		s.sweepAt = max(firstSweep, 2*len(s.scopes))
	}
	scope := newSharedScope()
	s.scopes[name] = scope
	return scope
}

func (s *sharedStore) everyWatcher() []*watcher {
	var changed []*watcher
	for _, scope := range s.scopes {
		changed = append(changed, scope.signal()...)
	}
	return changed
}

// callAll tells the watchers that are still registered. No lock is held.
func callAll(watchers []*watcher) {
	for _, w := range watchers {
		if !w.stopped.Load() {
			w.changed()
		}
	}
}

// InMemoryScope is one named budget of an [InMemorySynchronization].
//
// A provider that enforces one instance's part of a limit, because it is loose
// or has lost its backend, does it with [InMemoryScope.ClaimPart].
type InMemoryScope struct {
	provider *InMemorySynchronization
	name     string
}

var _ SynchronizationScope = (*InMemoryScope)(nil)

// Name returns the name that the budget is shared by.
func (s *InMemoryScope) Name() string { return s.name }

// Capabilities returns those of the provider.
func (s *InMemoryScope) Capabilities() Capabilities { return s.provider.Capabilities() }

// Snapshot returns that of the provider.
func (s *InMemoryScope) Snapshot() ProviderSnapshot { return s.provider.Snapshot() }

// Claim decides at once. The error is that of ctx, or matches
// [ErrInvalidConfig] or [ErrClosed].
func (s *InMemoryScope) Claim(ctx context.Context, claim SynchronizationClaim) (ClaimDecision, error) {
	return s.ClaimPart(ctx, claim, 1)
}

// ClaimPart is [InMemoryScope.Claim] under one part of each limit of the claim,
// which divisor instances share.
//
// A part of a concurrency limit is rounded down, but it is at least one slot,
// so that every instance can work. More instances than slots therefore exceed
// the limit together, by one slot each. A part of a rate is exact in the long
// run: a start costs its credits once for every instance, and one that costs
// more than can be available at once starts alone and is paid for with time. A fixed window pays with
// whole windows, so that the rate then stays below its part, not above it.
//
// The error also matches [ErrInvalidConfig] when divisor is not positive.
func (s *InMemoryScope) ClaimPart(ctx context.Context, claim SynchronizationClaim, divisor int) (ClaimDecision, error) {
	if err := s.check(claim, divisor); err != nil {
		return ClaimDecision{}, err
	}
	if err := ctx.Err(); err != nil {
		return ClaimDecision{}, err
	}
	var decision ClaimDecision
	err := s.enter(func(scope *sharedScope, now time.Time) (changed []*watcher) {
		decision, changed = scope.claim(claimKey{s.provider, claim.ID}, claim, divisor, now)
		return changed
	})
	return decision, err
}

// Adopt counts a claim that another scope has granted, even if that exceeds
// the limit. A provider calls it for every grant of its backend, so that the
// part it enforces after losing the backend includes the jobs that already
// run. The divisor is the one [InMemoryScope.ClaimPart] would get now: the
// credits of a rate claim count that many times. Give an adopted claim back
// like any other.
//
// The error matches [ErrInvalidConfig] or [ErrClosed].
func (s *InMemoryScope) Adopt(claim SynchronizationClaim, divisor int) error {
	if err := s.check(claim, divisor); err != nil {
		return err
	}
	return s.enter(func(scope *sharedScope, now time.Time) []*watcher {
		return scope.adopt(claimKey{s.provider, claim.ID}, claim, divisor, now)
	})
}

func (s *InMemoryScope) check(claim SynchronizationClaim, divisor int) error {
	if s.name == "" {
		return invalid("scope name", "must not be empty")
	}
	if divisor <= 0 {
		return invalid("divisor", "must be positive, got %d", divisor)
	}
	return claim.Validate()
}

// enter runs decide under the lock of an open instance, and then tells the
// watchers that decide returns.
func (s *InMemoryScope) enter(decide func(*sharedScope, time.Time) []*watcher) error {
	shared := s.provider.shared
	shared.mu.Lock()
	if s.provider.closed {
		shared.mu.Unlock()
		return &Error{Kind: ErrClosed}
	}
	changed := decide(shared.scope(s.name), shared.clock.Now())
	shared.mu.Unlock()
	callAll(changed)
	return nil
}

// Release gives a slot back. It never fails, and works after ctx has ended.
func (s *InMemoryScope) Release(_ context.Context, grant GrantedClaim) error {
	s.giveBack(grant.Claim.ID, false)
	return nil
}

// Withdraw gives back the slot and the credits of a job that never started. It
// never fails, and works after ctx has ended. The scope remembers what the last
// 1024 granted rate claims have spent. The credits of an older one stay spent.
func (s *InMemoryScope) Withdraw(_ context.Context, grant GrantedClaim) error {
	s.giveBack(grant.Claim.ID, true)
	return nil
}

func (s *InMemoryScope) giveBack(id string, unused bool) {
	p := s.provider
	p.shared.mu.Lock()
	var changed []*watcher
	if scope := p.shared.scopes[s.name]; scope != nil {
		changed = scope.giveBack(claimKey{p, id}, unused, p.shared.clock.Now())
	}
	p.shared.mu.Unlock()
	callAll(changed)
}

// Notify calls changed when a claim is given back or a newer configuration
// arrives after another claim was denied, and when an instance joins or leaves.
func (s *InMemoryScope) Notify(changed func()) (stop func()) {
	shared := s.provider.shared
	shared.mu.Lock()
	defer shared.mu.Unlock()
	scope := shared.scope(s.name)
	w := &watcher{changed: changed}
	scope.watchers = append(scope.watchers, w)
	return func() {
		w.stopped.Store(true)
		shared.mu.Lock()
		defer shared.mu.Unlock()
		scope.unwatch(w)
	}
}
