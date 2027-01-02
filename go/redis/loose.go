package redis

import (
	"context"
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// LooseRedisSynchronization lets every instance enforce its own part of each
// limit: the limit divided by the number of live instances, rounded down, but
// at least one. It sends Redis nothing for a single job.
//
// The sum over all instances can exceed a limit until the next sample after an
// instance has joined, and while there are more instances than the limit.
type LooseRedisSynchronization struct {
	*lifecycle
	healthcheck   *RedisHealthcheck
	local         *limitful.InMemorySynchronization
	resampleEvery time.Duration
	events        *limitful.EventSource
	watchers      watchers

	sampling  sync.Mutex // guards the fields below
	instances int        // as last sampled, or zero
	resized   bool       // instances changed since the last notification
	sampledAt time.Time
}

var _ limitful.SynchronizationProvider = (*LooseRedisSynchronization)(nil)

// NewLooseRedisSynchronization returns a loose synchronizer that borrows h.
// Close it before h. The error matches [limitful.ErrInvalidConfig].
func NewLooseRedisSynchronization(h *RedisHealthcheck, options ...LooseOption) (*LooseRedisSynchronization, error) {
	c, err := resolve(options, LooseOption.looseOption)
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, invalid("healthcheck", "must not be nil")
	}
	local, err := limitful.NewInMemorySynchronization(limitful.WithClock(h.clock))
	if err != nil {
		return nil, err
	}
	p := &LooseRedisSynchronization{
		lifecycle:     newLifecycle(),
		healthcheck:   h,
		local:         local,
		resampleEvery: c.resampleEvery,
		events:        limitful.NewEventSource(h.domain, h.clock),
	}
	h.join(p)
	p.sample()
	return p, nil
}

// Scope returns the budget with this name. Equal names share one budget.
func (p *LooseRedisSynchronization) Scope(name string) limitful.SynchronizationScope {
	return &looseScope{provider: p, name: name, local: localScope(p.local, name)}
}

// Capabilities declares a loose synchronizer, which every utility accepts.
func (p *LooseRedisSynchronization) Capabilities() limitful.Capabilities {
	return limitful.Capabilities{Mode: "redis-loose", Loose: true, Membership: true, HealthAndDegradation: true}
}

// Snapshot returns the membership that limits are divided by and the health of
// Redis.
func (p *LooseRedisSynchronization) Snapshot() limitful.ProviderSnapshot {
	s := p.healthcheck.Snapshot()
	instances := p.members(s)
	s.LiveInstances, s.LimitDivisor = instances, max(instances, 1)
	s.Degraded = s.Degraded || p.isClosed()
	return s
}

// Subscribe returns a stream of Degraded, Reconciling and Recovered events.
func (p *LooseRedisSynchronization) Subscribe(buffer int) *limitful.Subscription {
	return p.events.Subscribe(buffer)
}

// Close refuses further claims. The healthcheck and the client stay open.
func (p *LooseRedisSynchronization) Close() {
	p.shutdown(
		func() { p.healthcheck.leave(p) },
		func() {
			p.local.Close() // calls every function registered with Notify
			p.events.Close()
		},
	)
}

// reconcile takes over the number of instances when a sample is due. Redis
// knows nothing of this synchronizer, so there is nothing else to do. Claims
// may be waiting for this heartbeat to end, so notify tells the watchers.
func (p *LooseRedisSynchronization) reconcile() error {
	p.sampling.Lock()
	due := p.instances == 0 || p.healthcheck.clock.Now().Sub(p.sampledAt) >= p.resampleEvery
	p.sampling.Unlock()
	if due {
		p.sample()
	}
	return nil
}

func (p *LooseRedisSynchronization) notify(e limitful.Event) {
	if e.Kind == limitful.Recovered {
		p.sample()
	}
	p.sampling.Lock()
	resized := p.resized
	p.resized = false
	p.sampling.Unlock()
	if e.Kind != 0 {
		p.events.Emit(relay(e))
	}
	if e.Kind != 0 || resized {
		p.watchers.signal()
	}
}

// sample takes over the last known number of instances. Before Redis is back, a
// sample can only make this instance's part smaller.
func (p *LooseRedisSynchronization) sample() {
	health := p.healthcheck.Snapshot()
	instances := health.LiveInstances
	if instances == 0 {
		return
	}
	p.sampling.Lock()
	defer p.sampling.Unlock()
	if health.Degraded {
		instances = max(instances, p.instances)
	}
	p.resized = p.resized || instances != p.instances
	p.instances, p.sampledAt = instances, p.healthcheck.clock.Now()
}

func (p *LooseRedisSynchronization) sampled() int {
	p.sampling.Lock()
	defer p.sampling.Unlock()
	return p.instances
}

// members returns the number of instances to divide by when the healthcheck
// reports health: the last sample, and while Redis is away no fewer than the
// healthcheck last counted. A sample can be a whole interval old, and nothing
// brings a newer one until Redis is back.
func (p *LooseRedisSynchronization) members(health limitful.ProviderSnapshot) int {
	if health.Degraded {
		return max(p.sampled(), health.LiveInstances)
	}
	return p.sampled()
}

// looseScope is one named budget of a [LooseRedisSynchronization].
type looseScope struct {
	provider *LooseRedisSynchronization
	name     string
	local    *limitful.InMemoryScope
}

func (s *looseScope) Name() string                        { return s.name }
func (s *looseScope) Capabilities() limitful.Capabilities { return s.provider.Capabilities() }
func (s *looseScope) Snapshot() limitful.ProviderSnapshot { return s.provider.Snapshot() }

func (s *looseScope) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	if err := checkClaim(s.name, claim); err != nil {
		return limitful.ClaimDecision{}, err
	}
	p := s.provider
	if !p.begin() {
		return limitful.ClaimDecision{}, errClosed
	}
	defer p.end()
	// Before the first heartbeat nobody knows how many instances there are.
	if state, _, settled := p.healthcheck.state(); state == joining {
		select {
		case <-settled:
		case <-ctx.Done():
			return limitful.ClaimDecision{}, ctx.Err()
		case <-p.closing:
			return limitful.ClaimDecision{}, errClosed
		}
	}
	return s.local.ClaimPart(ctx, claim, p.healthcheck.divisor(claim, p.members(p.healthcheck.Snapshot())))
}

func (s *looseScope) Release(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.local.Release(ctx, grant)
}

func (s *looseScope) Withdraw(ctx context.Context, grant limitful.GrantedClaim) error {
	return s.local.Withdraw(ctx, grant)
}

func (s *looseScope) Notify(changed func()) (stop func()) {
	stopLocal, stopShared := s.local.Notify(changed), s.provider.watchers.add(changed)
	return func() {
		stopLocal()
		stopShared()
	}
}
