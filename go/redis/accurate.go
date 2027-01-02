package redis

import (
	"context"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
)

const (
	// sweepScopesAt is how many scopes may exist before unused ones are looked
	// for.
	sweepScopesAt = 64
	// reconcilesAtOnce bounds the scopes that reconcile in parallel, so that a
	// heartbeat leaves connections of the client to the claims.
	reconcilesAtOnce = 8
)

// RedisSynchronization asks Redis for every start. A limit holds exactly
// across all instances while Redis is healthy, at the price of one call for
// each start and one for each release.
//
// A claim that Redis does not answer within the backend timeout is decided
// locally, and so are all later ones until Redis is back: each instance then
// enforces its own part of every limit. Before the whole limit applies again,
// every instance has had the time to record in Redis what it runs, which takes
// about one heartbeat interval.
//
// If Redis loses data and no instance notices, as after an eviction, a
// failover that drops writes or a FLUSHALL, a limit can be exceeded until each
// instance has sent its next heartbeat.
//
// A crashed instance's claims lapse after [WithStaleAfter].
type RedisSynchronization struct { //nolint:revive // the name is the same in every language
	*lifecycle
	healthcheck *RedisHealthcheck
	backend     *backend
	local       *limitful.InMemorySynchronization
	events      *limitful.EventSource

	scopesMu sync.Mutex
	scopes   map[string]*accurateBudget
	sweepAt  int

	// Calls that the heartbeats of all scopes have on their way. They share the
	// client's connections with each other and with claims.
	renewing chan struct{} // at most heartbeatCalls
	touching chan struct{} // one of those may be a touch
}

var _ limitful.SynchronizationProvider = (*RedisSynchronization)(nil)

// NewRedisSynchronization returns an accurate synchronizer that borrows h.
// Close it before h. The error matches [limitful.ErrInvalidConfig].
func NewRedisSynchronization(h *RedisHealthcheck, options ...AccurateOption) (*RedisSynchronization, error) {
	if _, err := resolve(options, AccurateOption.accurateOption); err != nil {
		return nil, err
	}
	if h == nil {
		return nil, invalid("healthcheck", "must not be nil")
	}
	local, err := limitful.NewInMemorySynchronization(limitful.WithClock(h.clock))
	if err != nil {
		return nil, err
	}
	p := &RedisSynchronization{
		lifecycle:   newLifecycle(),
		healthcheck: h,
		backend:     h.backend.share(),
		local:       local,
		events:      limitful.NewEventSource(h.domain, h.clock),
		scopes:      make(map[string]*accurateBudget),
		sweepAt:     sweepScopesAt,
		renewing:    make(chan struct{}, heartbeatCalls),
		touching:    make(chan struct{}, 1),
	}
	h.join(p)
	return p, nil
}

// Scope returns the budget with this name. Equal names under one key prefix
// share one budget, in every process.
func (p *RedisSynchronization) Scope(name string) limitful.SynchronizationScope {
	return &accurateScope{provider: p, name: name}
}

// Capabilities declares everything a utility can need.
func (p *RedisSynchronization) Capabilities() limitful.Capabilities {
	return limitful.Capabilities{
		Mode:       "redis",
		Membership: true, HealthAndDegradation: true,
		AtomicConcurrencyClaim: true, AtomicGroupedClaim: true, AtomicThroughputReservation: true,
		Leases: true, IdempotentIdentities: true,
		AuthoritativeTime: true, ConfigurationEpoch: true,
	}
}

// Snapshot returns the last known membership and the health of Redis. Limits
// are divided only while it is degraded.
func (p *RedisSynchronization) Snapshot() limitful.ProviderSnapshot {
	s := p.healthcheck.Snapshot()
	if !s.Degraded {
		s.LimitDivisor = 1
	}
	s.Degraded = s.Degraded || p.isClosed()
	return s
}

// Subscribe returns a stream of Degraded, Reconciling and Recovered events,
// and of a Failed event if Close cannot give back every claim.
func (p *RedisSynchronization) Subscribe(buffer int) *limitful.Subscription {
	return p.events.Subscribe(buffer)
}

// Close gives back every claim of this synchronizer. It waits until the client
// has returned from every call, like [RedisHealthcheck.Close]. What Redis
// cannot be told lapses by itself after [WithStaleAfter]. The healthcheck and
// the client stay open.
func (p *RedisSynchronization) Close() {
	p.shutdown(
		func() { p.healthcheck.leave(p) },
		func() {
			p.backend.wait() // a late claim must not follow its own removal
			for _, b := range p.budgets() {
				if err := b.clear(); err != nil {
					p.events.Emit(limitful.Event{Kind: limitful.Failed, Reason: "close", Err: err})
					break
				}
			}
			p.backend.wait()
			p.local.Close()
			for _, b := range p.budgets() {
				b.watchers.signal()
			}
			p.events.Close()
		},
	)
}

// reconcile brings every scope's keys in line with what this instance holds.
func (p *RedisSynchronization) reconcile() error {
	if !p.begin() {
		return nil
	}
	defer p.end()
	budgets := p.budgets()
	errs := make(chan error, len(budgets))
	slots := make(chan struct{}, reconcilesAtOnce)
	for _, b := range budgets {
		slots <- struct{}{}
		go func() {
			errs <- b.reconcile()
			<-slots
		}()
	}
	var failure error
	for range budgets {
		if err := <-errs; err != nil {
			failure = err
		}
	}
	return failure
}

func (p *RedisSynchronization) notify(e limitful.Event) {
	if e.Kind == 0 {
		// Another process may have given something back without any message.
		for _, b := range p.budgets() {
			b.signalAwaited()
		}
		return
	}
	p.events.Emit(relay(e))
	for _, b := range p.budgets() {
		b.watchers.signal()
	}
}

func (p *RedisSynchronization) budgets() []*accurateBudget {
	p.scopesMu.Lock()
	defer p.scopesMu.Unlock()
	budgets := make([]*accurateBudget, 0, len(p.scopes))
	for _, b := range p.scopes {
		budgets = append(budgets, b)
	}
	return budgets
}

// budget returns the state behind a name and keeps it until unpin is called.
func (p *RedisSynchronization) budget(name string) (b *accurateBudget, unpin func()) {
	p.scopesMu.Lock()
	defer p.scopesMu.Unlock()
	b = p.scopes[name]
	if b == nil {
		if len(p.scopes) >= p.sweepAt {
			p.sweep()
		}
		b = newAccurateBudget(p, name)
		p.scopes[name] = b
	}
	b.pins++
	return b, func() {
		p.scopesMu.Lock()
		defer p.scopesMu.Unlock()
		b.pins--
	}
}

// sweep forgets scopes whose state says nothing. p.scopesMu is held.
func (p *RedisSynchronization) sweep() {
	for name, b := range p.scopes {
		if b.pins == 0 && b.idle() {
			b.stopLocal()
			delete(p.scopes, name)
		}
	}
	p.sweepAt = max(sweepScopesAt, 2*len(p.scopes))
}

// accurateScope is one named budget of a [RedisSynchronization].
type accurateScope struct {
	provider *RedisSynchronization
	name     string
}

func (s *accurateScope) Name() string                        { return s.name }
func (s *accurateScope) Capabilities() limitful.Capabilities { return s.provider.Capabilities() }
func (s *accurateScope) Snapshot() limitful.ProviderSnapshot { return s.provider.Snapshot() }

func (s *accurateScope) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	if err := checkClaim(s.name, claim); err != nil {
		return limitful.ClaimDecision{}, err
	}
	if err := ctx.Err(); err != nil {
		return limitful.ClaimDecision{}, err
	}
	p := s.provider
	if !p.begin() {
		return limitful.ClaimDecision{}, errClosed
	}
	b, unpin := p.budget(s.name)
	type answer struct {
		decision limitful.ClaimDecision
		err      error
	}
	answers := make(chan answer)
	go func() {
		defer p.end()
		defer unpin()
		decision, err := b.decide(ctx, claim)
		select {
		case answers <- answer{decision, err}:
		case <-ctx.Done():
			// The caller has gone, so nobody will use or return the grant.
			if decision.Granted != nil {
				b.giveBack(claim, true) //nolint:contextcheck // ctx has ended
			}
		}
	}()
	select {
	case a := <-answers:
		return a.decision, a.err
	case <-ctx.Done():
		return limitful.ClaimDecision{}, ctx.Err()
	}
}

// Release gives back a slot. Redis is told before it returns, unless ctx ends
// first or Redis is away; then that happens in the background.
func (s *accurateScope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.giveBack(ctx, grant.Claim, false)
}

// Withdraw gives back a slot and credits, like Release.
func (s *accurateScope) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.giveBack(ctx, grant.Claim, true)
}

func (s *accurateScope) giveBack(ctx context.Context, claim limitful.SynchronizationClaim, unused bool) error {
	p := s.provider
	if s.name == "" || !p.begin() {
		return nil // Close gives everything back.
	}
	b, unpin := p.budget(s.name)
	done := make(chan struct{})
	go func() { //nolint:contextcheck // must finish although ctx ends
		defer p.end()
		defer unpin()
		defer close(done)
		b.giveBack(claim, unused)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *accurateScope) Notify(changed func()) (stop func()) {
	b, unpin := s.provider.budget(s.name)
	defer unpin()
	stopWatching := b.watchers.add(changed)
	return func() {
		stopWatching()
		b.disconnected()
	}
}

// localScope returns a scope of the in-memory provider that can also adopt.
func localScope(p *limitful.InMemorySynchronization, name string) *limitful.InMemoryScope {
	return p.Scope(name).(*limitful.InMemoryScope)
}
