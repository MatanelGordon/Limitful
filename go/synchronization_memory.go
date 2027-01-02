package limitful

import (
	"context"
	"sync"
	"time"
)

const (
	// heartbeatEvery and staleAfter only matter between instances that share
	// one InMemorySynchronization through Join.
	heartbeatEvery = 10 * time.Second
	staleAfter     = 45 * time.Second
	// firstSweep is how many scopes, or groups of one scope, may exist before
	// unused ones are looked for.
	firstSweep = 64
)

// InMemorySynchronization shares limits by name inside one process. It is a
// rehearsal of a shared backend, and the part that providers build on to
// enforce one instance's part of a limit. It coordinates nothing between
// processes. A single controller does not need it.
//
// Controllers that use the same scope of it share that scope's limits. To
// rehearse several replicas, let further instances [InMemorySynchronization.Join].
type InMemorySynchronization struct {
	shared *sharedStore
	clock  Clock // schedules this instance's own heartbeat
	events *EventSource
	done   chan struct{}

	// Guarded by the lock of shared.
	closed   bool
	seen     time.Time // the last sign of life, on the shared clock
	stopBeat func() bool
	lost     []lostClaim // claims taken away when others thought it dead
}

var _ SynchronizationProvider = (*InMemorySynchronization)(nil)

// sharedStore is what the instances have in common. One lock makes every claim
// indivisible.
type sharedStore struct {
	clock Clock // the one clock that limits and leases go by

	mu      sync.Mutex
	members map[*InMemorySynchronization]struct{}
	scopes  map[string]*sharedScope
	sweepAt int
}

type lostClaim struct {
	scope string
	id    string
	claim SynchronizationClaim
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
	p := newInstance(shared, c.clock)
	shared.members[p] = struct{}{}
	return p, nil
}

func newInstance(shared *sharedStore, clock Clock) *InMemorySynchronization {
	return &InMemorySynchronization{
		shared: shared,
		clock:  clock,
		events: NewEventSource(nextID("in-memory"), clock),
		done:   make(chan struct{}),
		seen:   shared.clock.Now(),
	}
}

// Join returns the provider of one more instance with the same limits, as a
// second replica would have. Close it by itself.
//
// While there are several, each instance renews its membership every 10 seconds
// and removes the ones that have not done so for 45 seconds, together with
// their claims. [WithClock] gives the new instance a clock of its own for that.
// An instance whose clock stands still is therefore a replica that hangs.
//
// The error matches [ErrInvalidConfig] when an option has an invalid value and
// [ErrClosed] when this provider is closed.
func (p *InMemorySynchronization) Join(options ...SynchronizationOption) (*InMemorySynchronization, error) {
	c, err := resolve(options, SynchronizationOption.synchronizationOption)
	if err != nil {
		return nil, err
	}
	if !c.has("WithClock") {
		c.clock = p.clock
	}
	s := p.shared
	s.mu.Lock()
	if p.closed {
		s.mu.Unlock()
		return nil, &Error{Kind: ErrClosed}
	}
	joined := newInstance(s, c.clock)
	s.members[joined] = struct{}{}
	s.beat()
	changed := s.everyWatcher()
	s.mu.Unlock()
	callAll(changed)
	return joined, nil
}

// Scope returns the budget with this name, an [*InMemoryScope].
func (p *InMemorySynchronization) Scope(name string) SynchronizationScope {
	return &InMemoryScope{provider: p, name: name}
}

// Capabilities declares everything: one lock and one clock are behind all
// claims.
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
// every claim is checked against the whole limit. After Close it is degraded,
// because nothing is shared any more.
func (p *InMemorySynchronization) Snapshot() ProviderSnapshot {
	p.shared.mu.Lock()
	defer p.shared.mu.Unlock()
	return ProviderSnapshot{LiveInstances: len(p.shared.members), LimitDivisor: 1, Degraded: p.closed}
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
	p.closed, p.lost = true, nil
	delete(s.members, p)
	for _, scope := range s.scopes {
		scope.evict(p)
	}
	if p.stopBeat != nil {
		p.stopBeat()
		p.stopBeat = nil
	}
	changed := s.everyWatcher()
	s.mu.Unlock()
	callAll(changed)
	p.events.Close()
	close(p.done)
}

// Done returns a channel that is closed when [InMemorySynchronization.Close]
// has finished.
func (p *InMemorySynchronization) Done() <-chan struct{} { return p.done }

// beat arms the heartbeat of every instance that has none. A single instance
// needs none: nobody is there to miss it. The lock is held.
func (s *sharedStore) beat() {
	if len(s.members) < 2 {
		return
	}
	for p := range s.members {
		if p.stopBeat == nil {
			p.stopBeat = p.clock.AfterFunc(heartbeatEvery, p.heartbeat)
		}
	}
}

// heartbeat renews the membership and removes the instances that have stopped
// doing so. Every instance does this, so that no single one is responsible.
func (p *InMemorySynchronization) heartbeat() {
	s := p.shared
	s.mu.Lock()
	if p.closed {
		s.mu.Unlock()
		return
	}
	p.stopBeat = nil
	now := s.clock.Now()
	membership := p.live(now)
	for peer := range s.members {
		if now.Sub(peer.seen) <= staleAfter {
			continue
		}
		delete(s.members, peer)
		for name, scope := range s.scopes {
			for _, claim := range scope.evict(peer) {
				peer.lost = append(peer.lost, lostClaim{scope: name, id: claim.ID, claim: claim})
			}
		}
		membership = true
	}
	s.beat()
	var changed []func()
	if membership {
		changed = s.everyWatcher()
	}
	s.mu.Unlock()
	callAll(changed)
}

// live notes a sign of life of p. An instance that had been removed joins
// again, and the jobs it still runs count again, before it can get anything
// new. It reports whether that happened. The lock is held.
func (p *InMemorySynchronization) live(now time.Time) bool {
	p.seen = now
	s := p.shared
	if _, member := s.members[p]; member {
		return false
	}
	s.members[p] = struct{}{}
	for _, lost := range p.lost {
		s.scope(lost.scope).adopt(claimKey{p, lost.id}, lost.claim, 1, now)
	}
	p.lost = nil
	s.beat()
	return true
}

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

func (s *sharedStore) everyWatcher() []func() {
	var changed []func()
	for _, scope := range s.scopes {
		changed = append(changed, scope.signal()...)
	}
	return changed
}

func callAll(functions []func()) {
	for _, fn := range functions {
		fn()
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
// more than can be available at once starts alone and is paid for with time.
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
	err := s.enter(func(scope *sharedScope, now time.Time) {
		decision = scope.claim(claimKey{s.provider, claim.ID}, claim, divisor, now)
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
	return s.enter(func(scope *sharedScope, now time.Time) {
		scope.adopt(claimKey{s.provider, claim.ID}, claim, divisor, now)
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

// enter runs decide under the lock, for a live instance.
func (s *InMemoryScope) enter(decide func(*sharedScope, time.Time)) error {
	shared := s.provider.shared
	shared.mu.Lock()
	if s.provider.closed {
		shared.mu.Unlock()
		return &Error{Kind: ErrClosed}
	}
	now := shared.clock.Now()
	rejoined := s.provider.live(now)
	decide(shared.scope(s.name), now)
	var changed []func()
	if rejoined {
		changed = shared.everyWatcher()
	}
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
// never fails, and works after ctx has ended.
func (s *InMemoryScope) Withdraw(_ context.Context, grant GrantedClaim) error {
	s.giveBack(grant.Claim.ID, true)
	return nil
}

func (s *InMemoryScope) giveBack(id string, unused bool) {
	p := s.provider
	p.shared.mu.Lock()
	for i, lost := range p.lost {
		if lost.scope == s.name && lost.id == id {
			p.lost = append(p.lost[:i], p.lost[i+1:]...)
			break
		}
	}
	var changed []func()
	if scope := p.shared.scopes[s.name]; scope != nil {
		changed = scope.giveBack(claimKey{p, id}, unused, p.shared.clock.Now())
	}
	p.shared.mu.Unlock()
	callAll(changed)
}

// Notify calls changed when a claim is given back after another was denied,
// and when an instance joins, leaves or is removed.
func (s *InMemoryScope) Notify(changed func()) (stop func()) {
	shared := s.provider.shared
	shared.mu.Lock()
	defer shared.mu.Unlock()
	scope := shared.scope(s.name)
	w := &watcher{changed: changed}
	scope.watchers = append(scope.watchers, w)
	return func() {
		shared.mu.Lock()
		defer shared.mu.Unlock()
		scope.unwatch(w)
	}
}
