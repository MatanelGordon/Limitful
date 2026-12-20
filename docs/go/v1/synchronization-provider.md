# SynchronizationProvider

## Quick start

If a limit is local, omit synchronization. To coordinate replicas, inject a
named scope from a provider owned by the application.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func payments(p limitful.SynchronizationProvider) (*limitful.RateController, error) {
	return limitful.NewRateController(40, limitful.WithMaxQueued(400),
		limitful.WithSynchronization(p.Scope("payments")))
}
```

## How it behaves

The [provider contract](../../utilities/synchronization-provider.md) shares
permission, **not jobs**. Scope names identify budgets; membership identifies
live process incarnations. Don't reuse an unrelated service's scope. An
accurate provider atomically claims each launch while healthy. A loose one
applies a finite local allocation and can temporarily overshoot as membership
changes. Neither is a durable broker.

The public `SynchronizationProvider` interface has these methods:

| Method | Result | Use |
| --- | --- | --- |
| `Scope(name string)` | `SynchronizationScope` | Borrow a domain; checked on binding |
| `Capabilities()` | `Capabilities` | Value describing mode and supported operations |
| `Snapshot()` | `ProviderSnapshot` | Membership and degradation |
| `Subscribe(buffer int)` | `*Subscription` | Health events |
| `Close()` | none | Join after controllers stop |
| `Done()` | `<-chan struct{}` | Completion broadcast |

`SynchronizationScope` is an interface with `Name() string`, `Capabilities() Capabilities`,
`Claim(context.Context, SynchronizationClaim) (ClaimDecision, error)` and
`Release(context.Context, GrantedClaim) error`. Controllers call these, not
application jobs. A claim carries stable `ID`, `InstanceID`, `Group` strings,
`Limit`, `GlobalConcurrency`, `Cost` ints, `Per time.Duration`, `Strategy ThroughputStrategy`
and `Epoch uint64` as applicable. A decision has `Granted *GrantedClaim`
or denial with `RetryAt time.Time` (zero: wait for a signal). A grant has
`ID string` and `ExpiresAt time.Time`. Use coordination time, not a local
monotonic timestamp. Release concurrency claims only; never refund a start.

## Recipes

### Separate independent budgets

Share the provider, not the scope. An accurate throughput provider needs
authoritative time, idempotent reservations and configuration epochs.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func search(p limitful.SynchronizationProvider) (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(100, time.Second, limitful.SlidingWindow(),
		limitful.WithMaxQueued(500), limitful.WithSynchronization(p.Scope("search")))
}
```

### Exercise the same path in one process

`InMemorySynchronization` is explicit, not the default. This local rehearsal
cannot coordinate other processes. Reverse defer order keeps the provider
alive while accepted work drains.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func rehearse(serve func(limitful.Controller) error) error {
	p, err := limitful.NewInMemorySynchronization()
	if err != nil {
		return err
	}
	defer p.Close()
	c, err := limitful.NewRateController(4, limitful.WithMaxQueued(40),
		limitful.WithSynchronization(p.Scope("invoice")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return serve(c)
}
```

### Check for atomic grouped claims

Ask for an accurate grouped provider when financial lanes require exact
joint admission. This application-level check does not replace construction
validation of leases, identities and health.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func bank(p limitful.SynchronizationProvider) (*limitful.GroupedRateController[string], error) {
	caps := p.Capabilities()
	if !caps.AtomicGroupedClaim {
		return nil, errors.New("bank requires joint atomic claims")
	}
	return limitful.NewGroupedRateController([]limitful.Group[string]{
		{Name: "wire", Concurrency: 4, MaxQueued: 40, Match: func(s string) bool { return s == "wire" }},
	}, limitful.WithGlobalConcurrency(4), limitful.WithSynchronization(p.Scope("bank")))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithSynchronization` | `SynchronizationScope` | nil | No provider, no membership traffic |
| `NewInMemorySynchronization` options | `...SynchronizationOption` | none | Optional clock |
| Scope name | `string` | required when binding | Shared domain across replicas |
| `Capabilities` | bool fields plus `Mode string` | provider-declared | `Membership`, `HealthAndDegradation`, `AtomicConcurrencyClaim`, `AtomicGroupedClaim`, `AtomicThroughputReservation`, `Leases`, `IdempotentIdentities`, `AuthoritativeTime`, `ConfigurationEpoch` |
| Backend timeout | `time.Duration` | 500 ms | Timeout means outage, not ordinary denial |
| `WithClock` | `Clock` | system | Local scheduling only |

Accurate rate requires atomic concurrency, stable identity sets and leases.
Workers coordinate allocation, not individual payloads. Dynamic children need
their own policy capabilities. Batch coordination covers ownership only.
See the [requirement matrix](../../utilities/synchronization-provider.md#requirement-matrix).

## Errors and outcomes

Insufficient capabilities fail configuration rather than silently switching
to loose. Runtime loss instead keeps a finite local share. Surface that
weakened guarantee to operators without claiming a healthy global limit.

```go
package examples

import (
	"errors"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func inspect(log *slog.Logger, p limitful.SynchronizationProvider, err error) error {
	if errors.Is(err, limitful.ErrInvalidConfig) {
		log.Error("check provider capabilities", "cause", err)
	}
	if s := p.Snapshot(); s.Degraded {
		log.Warn("local enforcement", "share", s.LocalShare)
	}
	return err
}
```

## Cancellation and deadlines

A claim timeout is uncertain, not proof of denial. Continue under the
reported local share; reconcile the same identity after recovery. A cancelled
queued request cannot launch after a late grant. Close controllers, then
providers, then their shared healthcheck. Close failures are reported as events.

## Composition

[Retry](retry-decorator.md) performs fresh admission per user attempt; a
transport replay of the **same** claim must be idempotent. Use one atomic
grouped operation rather than sequential global and group claims. See
[Redis](redis-synchronization.md) for concrete lifetimes.

Build the coordinated gate once. Every read attempt goes through it, while
the provider retains ownership of any uncertain backend operation.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func readLedger(ctx context.Context, p limitful.SynchronizationProvider, get func(context.Context) error) error {
	c, err := limitful.NewRateController(8, limitful.WithMaxQueued(80),
		limitful.WithSynchronization(p.Scope("ledger")))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.Do(a, get)
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
}
```

## Observability

`Snapshot().LiveInstances`, `.Degraded`, `.LocalShare` and `.Reconciling`
distinguish local continuation from restored coordination. Observe
`Degraded`, `Reconciling` and `Recovered` transitions.

## Testing

With a local provider a clock-driven execution timeout must return the slot
before the next observation. No network or real-time assertions are needed.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func TestLocalRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1),
			limitful.WithSynchronization(p.Scope("test")), limitful.WithExecutionTimeout(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		err = c.Do(t.Context(), func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		if !errors.Is(err, limitful.ErrTimedOut) || c.Snapshot().InFlight != 0 {
			t.Fatalf("release failed: %v", err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Structural scope | Provider interfaces | [Consumer-side interfaces, explicit ownership](decisions.md#go-018-how-much-of-effect-translates) |
