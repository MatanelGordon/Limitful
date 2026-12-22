// Package redis stubs github.com/MatanelGordon/Limitful/go/redis
// (redis-synchronization.md). Bodies panic.
package redis

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
	goredis "github.com/redis/go-redis/v9"
)

// OutageMembership is the degraded-membership policy.
type OutageMembership int

// Frozen never increases a degraded share.
const Frozen OutageMembership = iota

type (
	// HealthcheckOption configures NewRedisHealthcheck.
	HealthcheckOption interface{ healthcheckOption() }
	// LooseOption configures NewLooseRedisSynchronization.
	LooseOption interface{ looseOption() }
	// AccurateOption configures NewRedisSynchronization (none documented).
	AccurateOption interface{ accurateOption() }
)

type healthcheckOpt struct{}

func (healthcheckOpt) healthcheckOption() {}

type looseOpt struct{}

func (looseOpt) looseOption() {}

func WithInstanceID(id string) HealthcheckOption                { panic("unimplemented") }
func WithKeyPrefix(prefix string) HealthcheckOption             { panic("unimplemented") }
func WithHeartbeatEvery(d time.Duration) HealthcheckOption      { panic("unimplemented") }
func WithStaleAfter(d time.Duration) HealthcheckOption          { panic("unimplemented") }
func WithBackendTimeout(d time.Duration) HealthcheckOption      { panic("unimplemented") }
func WithOutageMembership(m OutageMembership) HealthcheckOption { panic("unimplemented") }
func WithStartupLocalShare(n int) HealthcheckOption             { panic("unimplemented") }
func WithClock(c limitful.Clock) HealthcheckOption              { panic("unimplemented") }
func WithResampleEvery(d time.Duration) LooseOption             { panic("unimplemented") }

// RedisHealthcheck is one process membership domain.
type RedisHealthcheck struct{}

func NewRedisHealthcheck(client goredis.UniversalClient, domain string, options ...HealthcheckOption) (*RedisHealthcheck, error) {
	panic("unimplemented")
}

func (h *RedisHealthcheck) Snapshot() limitful.ProviderSnapshot         { panic("unimplemented") }
func (h *RedisHealthcheck) Subscribe(buffer int) *limitful.Subscription { panic("unimplemented") }
func (h *RedisHealthcheck) Close()                                      { panic("unimplemented") }
func (h *RedisHealthcheck) Done() <-chan struct{}                       { panic("unimplemented") }

// RedisSynchronization is the accurate provider.
type RedisSynchronization struct{}

func NewRedisSynchronization(h *RedisHealthcheck, options ...AccurateOption) (*RedisSynchronization, error) {
	panic("unimplemented")
}

func (p *RedisSynchronization) Scope(name string) limitful.SynchronizationScope {
	panic("unimplemented")
}
func (p *RedisSynchronization) Capabilities() limitful.Capabilities         { panic("unimplemented") }
func (p *RedisSynchronization) Snapshot() limitful.ProviderSnapshot         { panic("unimplemented") }
func (p *RedisSynchronization) Subscribe(buffer int) *limitful.Subscription { panic("unimplemented") }
func (p *RedisSynchronization) Close()                                      { panic("unimplemented") }
func (p *RedisSynchronization) Done() <-chan struct{}                       { panic("unimplemented") }

// LooseRedisSynchronization divides capacity by sampled membership.
type LooseRedisSynchronization struct{}

func NewLooseRedisSynchronization(h *RedisHealthcheck, options ...LooseOption) (*LooseRedisSynchronization, error) {
	panic("unimplemented")
}

func (p *LooseRedisSynchronization) Scope(name string) limitful.SynchronizationScope {
	panic("unimplemented")
}
func (p *LooseRedisSynchronization) Capabilities() limitful.Capabilities { panic("unimplemented") }
func (p *LooseRedisSynchronization) Snapshot() limitful.ProviderSnapshot { panic("unimplemented") }
func (p *LooseRedisSynchronization) Subscribe(buffer int) *limitful.Subscription {
	panic("unimplemented")
}
func (p *LooseRedisSynchronization) Close()                { panic("unimplemented") }
func (p *LooseRedisSynchronization) Done() <-chan struct{} { panic("unimplemented") }

var (
	_ limitful.SynchronizationProvider = (*RedisSynchronization)(nil)
	_ limitful.SynchronizationProvider = (*LooseRedisSynchronization)(nil)
	_                                  = healthcheckOpt{}
	_                                  = looseOpt{}
)
