# Redis synchronization

## Quick start

Use `github.com/MatanelGordon/Limitful/go/redis` with an existing go-redis
v9 client. Create one `RedisHealthcheck` per process membership domain.
The second argument is the domain, not a user ID. After validation the
healthcheck joins in the background: an unreachable Redis is a
[degradation](#errors-and-outcomes), not an error. It needs Redis 5 or newer, or a
compatible server, and works with Redis Cluster. A `redis.Ring` is refused, because
its clients can disagree about where a key lives.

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

Each process sends a heartbeat to Redis. That tells every process how many are
alive, and removes the claims of one that died. All times in Redis are the
server's own, so the clocks of your machines need not agree.

| Synchronizer | Calls to Redis | Guarantee |
| --- | --- | --- |
| `RedisSynchronization` | One per start and one per release | The limit holds exactly across all processes while Redis is healthy |
| `LooseRedisSynchronization` | Heartbeats only | Each process enforces the limit divided by the number of live processes. The sum can exceed the limit briefly when one joins or leaves |

Pass a scope to a `RateController`. The other controllers refuse one at construction
so far.

**An outage never stops your jobs.** Each process then enforces its own part: the
limit divided by the last known number of processes, rounded down but at least one.
So with more processes than the limit, the sum exceeds it. The whole limit applies
again only after every process had the time to record in Redis what it runs. Until
then a start needs room in Redis as well as in the process's own part. The
[neutral specification](../../subsystems/redis-synchronization.md) owns these rules.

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
	c, err := limitful.NewRateController(200, limitful.WithMaxQueued(5000),
		limitful.WithSynchronization(p.Scope("analytics")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return serve(c)
}
```

### Bound startup during an outage

A process that starts while Redis is down does not know how many others there
are. Without `WithStartupLocalShare` it uses every limit in full; this one starts at
most one job at a time until Redis answers. `WithInstanceID` names the process for
your own diagnosis. A random part is always added, so a restarted process never
takes over the claims of the old one.

```go
package examples

import (
	"time"

	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func membership(client redis.UniversalClient, host string) (*lfredis.RedisHealthcheck, error) {
	return lfredis.NewRedisHealthcheck(client, "billing",
		lfredis.WithInstanceID(host), lfredis.WithKeyPrefix("billing:limitful"),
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
| `WithInstanceID` | `string` | random | Name of this process; a random part is always added |
| `WithKeyPrefix` | `string` | `limitful` | Start of every key. Services share limits only under the same prefix. No `{`, `}` or `%` |
| `WithHeartbeatEvery` | `time.Duration` | 10 s | How often this process says that it is alive |
| `WithStaleAfter` | `time.Duration` | 45 s | Silence after which the others remove a process and its claims. Must exceed two heartbeats plus the backend timeout |
| `WithBackendTimeout` | `time.Duration` | 500 ms | One call to Redis; a slower one means that Redis is down |
| `WithResampleEvery` | `time.Duration` | 1 minute | How often a loose synchronizer takes over the number of live processes. Shorter than a heartbeat has no effect |
| `WithOutageMembership` | `OutageMembership` | `Frozen` | The only policy so far: the part of a process may shrink during an outage, never grow |
| `WithStartupLocalShare` | `int` | each limit in full | Cap on every limit while this process has never reached Redis |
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

Close the controllers first, then the synchronizer, the healthcheck, and the client
last. Closing the synchronizer gives back every claim; what Redis cannot be told
lapses after `WithStaleAfter`. A claim whose answer got lost is not your concern: the
synchronizer finds out, and its job runs under the local part meanwhile. Caller
cancellation follows [controller rules](controller.md).

After an outage the whole limit applies again about one heartbeat interval after
Redis answers, once every process has had time to report what it runs. If Redis loses
data and no process sees an outage, as after an eviction, a failover that drops writes
or `FLUSHALL`, a limit can be exceeded until each process has sent its next heartbeat.

## Composition

Pass `p.Scope(name)` to the controller, not Redis commands to the job.
Retry the idempotent user operation outside the gate. Share a healthcheck
between accurate and loose providers, but don't mix their modes for one limit.

For example, share an accurate limit across search replicas. The caller retains
the provider through the final attempt.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

func query(ctx context.Context, p *lfredis.RedisSynchronization, search func(context.Context) error) error {
	c, err := limitful.NewRateController(6, limitful.WithMaxQueued(120),
		limitful.WithSynchronization(p.Scope("search")))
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
While `Degraded` is set, even an accurate provider divides every limit by
`LimitDivisor`.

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
			Addr: "127.0.0.1:6379", // never dialed; a host name could cause a DNS lookup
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
