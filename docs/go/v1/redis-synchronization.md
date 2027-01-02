# Redis synchronization

## Quick start

Use `github.com/MatanelGordon/Limitful/go/redis` with an existing go-redis
v9 client. Create one `RedisHealthcheck` per process membership domain.
The second argument is the domain, not a user ID. After validation the
healthcheck starts its first join immediately; failure is reported as degradation.

```go
package examples

import (
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func peers(client redis.UniversalClient) (*lfredis.RedisHealthcheck, error) {
	return lfredis.NewRedisHealthcheck(client, "checkout")
}
```

## How it behaves

[Redis synchronization](../../subsystems/redis-synchronization.md) uses one
sorted set with server-time heartbeat scores and unique process incarnation IDs.
Stale peers and their claims are cleaned up. Counts are set cardinalities,
never increment/decrement pairs. Accurate grouped operations must deliberately
co-locate their keys in a cluster hash slot; exact layout is
[Undecided](../../subsystems/redis-synchronization.md#open-items).

## Recipes

### Wire an accurate payment limit

The application's `serve` function blocks for the lifetime of the service.
Defer order releases the controller before its provider and healthcheck, then
closes the application's client, including on setup failure.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func checkout(opts *redis.Options, serve func(limitful.Controller) error) (err error) {
	client := redis.NewClient(opts)
	defer func() { err = errors.Join(err, client.Close()) }()
	h, err := lfredis.NewRedisHealthcheck(client, "checkout")
	if err != nil {
		return err
	}
	defer h.Close()
	p, err := lfredis.NewRedisSynchronization(h)
	if err != nil {
		return err
	}
	defer p.Close()
	c, err := limitful.NewRateController(80, limitful.WithMaxQueued(800),
		limitful.WithSynchronization(p.Scope("payments")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return serve(c)
}
```

### Prefer local checks for analytics

Borrow the same healthcheck. `LooseRedisSynchronization` divides nominal
capacity by sampled membership without a Redis call per item. Membership
changes can briefly overshoot, so don't use this for an exact contract.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

func analytics(h *lfredis.RedisHealthcheck, serve func(limitful.Controller) error) error {
	p, err := lfredis.NewLooseRedisSynchronization(h, lfredis.WithResampleEvery(time.Minute))
	if err != nil {
		return err
	}
	defer p.Close()
	c, err := limitful.NewThroughputController(20000, time.Minute, limitful.TokenBucket(2000),
		limitful.WithMaxQueued(5000), limitful.WithSynchronization(p.Scope("analytics")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return serve(c)
}
```

### Bound startup during an outage

Use a fresh incarnation ID on every process start. A conservative fallback
limits a new process that has never observed healthy membership.

```go
package examples

import (
	"time"

	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func membership(client redis.UniversalClient, incarnation string) (*lfredis.RedisHealthcheck, error) {
	return lfredis.NewRedisHealthcheck(client, "billing",
		lfredis.WithInstanceID(incarnation), lfredis.WithKeyPrefix("billing:limitful"),
		lfredis.WithHeartbeatEvery(10*time.Second), lfredis.WithStaleAfter(time.Minute),
		lfredis.WithBackendTimeout(500*time.Millisecond),
		lfredis.WithOutageMembership(lfredis.Frozen), lfredis.WithStartupLocalShare(1))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| Client, membership domain | `redis.UniversalClient`, `string` | required | Borrowed client and shared peer namespace |
| Healthcheck, accurate and loose options | `...HealthcheckOption`, `...AccurateOption`, `...LooseOption` | none | In `lfredis`; accurate currently needs only the healthcheck |
| `WithInstanceID` | `string` | generated | Restart-safe member identity |
| `WithKeyPrefix` | `string` | [Undecided](../../subsystems/redis-synchronization.md#defaults) | Isolation across services |
| `WithHeartbeatEvery`, `WithStaleAfter` | `time.Duration` | [Undecided](../../subsystems/redis-synchronization.md#defaults) | Expiry must safely exceed heartbeat |
| `WithBackendTimeout` | `time.Duration` | 500 ms | All backend calls |
| `WithResampleEvery` | `time.Duration` | about one minute | Loose membership sample |
| `WithOutageMembership` | `OutageMembership` | [Undecided](../../subsystems/redis-synchronization.md#open-items) | `Frozen` never increases degraded share; non-frozen behavior deferred |
| `WithStartupLocalShare` | `int` | utility limit | Cold-start fallback |
| `WithClock` | `limitful.Clock` | system | Local scheduling, never Redis time replacement |

## Errors and outcomes

Invalid options wrap `ErrInvalidConfig`. A runtime timeout switches to local
continuation, not a successful global claim or a shutdown. Report state
changes even when requests continue to return nil.

```go
package examples

import (
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func logHealth(log *slog.Logger, p limitful.SynchronizationProvider) {
	s := p.Snapshot()
	switch {
	case s.Reconciling:
		log.Info("checking uncertain claims")
	case s.Degraded:
		log.Warn("redis unavailable", "limit_divided_by", s.LimitDivisor)
	default:
		log.Info("membership available", "instances", s.LiveInstances)
	}
}
```

## Cancellation and deadlines

Keep the client alive through final leave and claim cleanup. A timed-out
claim may have committed. Reconcile the same identity after recovery; never
retry it as a second charge. Caller cancellation follows [controller rules](controller.md).

## Composition

Pass `p.Scope(name)` to the controller, not Redis commands to the job.
Retry the idempotent user operation outside the gate. Share a healthcheck
between accurate and loose providers, but don't mix their modes for one limit.

For example, share an accurate throughput reservation across search replicas.
The caller retains the provider through the final attempt.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

func query(ctx context.Context, p *lfredis.RedisSynchronization, search func(context.Context) error) error {
	c, err := limitful.NewThroughputController(60, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(120), limitful.WithSynchronization(p.Scope("search")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.Do(a, search)
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
}
```

## Observability

Healthcheck and provider expose `Snapshot()` and `Subscribe`. Record
`Degraded`, `Reconciling`, `Recovered` and `Failed`, not per-tenant labels.
While degraded even an accurate provider enforces only the reported share.
Rounding and remainder distribution are [Undecided](../../subsystems/redis-synchronization.md#open-items).

## Testing

Use a dialer that fails immediately: go-redis can keep dialing in its own
goroutine past the caller deadline. Fake time advances beyond the call bound; the membership
snapshot must report degradation, not an exact empty membership.

```go
package examples

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func TestRedisOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client := redis.NewClient(&redis.Options{
			Addr: "unused:6379",
			Dialer: func(context.Context, string, string) (net.Conn, error) {
				return nil, errors.New("redis offline")
			},
		})
		defer func() {
			if err := client.Close(); err != nil {
				t.Error(err)
			}
		}()
		h, err := lfredis.NewRedisHealthcheck(client, "test", lfredis.WithBackendTimeout(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer h.Close()
		<-time.After(2 * time.Second)
		synctest.Wait()
		if !h.Snapshot().Degraded {
			t.Error("missing outage signal")
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Redis adapter package | Script adapter | [go-redis client in a separate module](decisions.md#go-016-which-integrations-live-in-core) |
