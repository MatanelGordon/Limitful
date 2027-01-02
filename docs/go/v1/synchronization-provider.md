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

A job waits for the scope's answer before it starts, and counts as queued
meanwhile. A denied one stays queued. So that a free slot or credit can be asked
for, a job is taken into a full queue while every job in it still waits for an
answer. The queue can therefore hold more than `WithMaxQueued` or `MaxQueued`
says, if more jobs than that can be asked about at once: up to the concurrency
of the controller or group, and for a rate up to its limit or, for a token
bucket, its capacity. Queues, priorities and timeouts stay local to each
instance. The
advisory reads change too: `CanStartNow` knows only this instance's side, and
`EstimatedStartAt` reports nothing, because another instance may take the slot.

A [`ThroughputController`](throughput-controller.md) leaves the rate to the
scope, which counts the windows on its own clock. Only a deadline that has
passed is refused ahead of time, and `CreditsLeft` counts the starts of this
instance alone. If the scope fails altogether, for example because its provider
was closed first, the controller goes on with the whole rate for itself and
reports `Failed` events. Several jobs can be asked about at once, so a cheaper
job behind the front one may be granted, and start, while the front one is
denied.

A [grouped](grouped-rate-controller.md) or
[dynamic group](dynamic-group-controller.md) controller uses one scope for all
its groups. Each group claims under its name, together with
`WithGlobalConcurrency`, so both hold over all instances. After a notification
the controller looks at all its groups and asks again for those that were
denied, so each notification costs more, up to one claim for each of them, the
more groups there are.

The name of a dynamic group in the scope is its key as `fmt.Sprint` writes it:

- Keys written alike share one limit. A `String` method that hides the value, as
  one for secrets may, makes all keys one.
- The key `""` shares with the ungrouped controllers on the same scope.
- Every instance must write a key the same way. A pointer is written as an
  address, which means nothing to another process.
- The written key is part of the names of keys in a shared backend such as
  Redis, so do not use a secret that is written in clear.

The public `SynchronizationProvider` interface has these methods:

| Method | Result | Use |
| --- | --- | --- |
| `Scope(name string)` | `SynchronizationScope` | Borrow a domain; checked on binding |
| `Capabilities()` | `Capabilities` | Value describing mode and supported operations |
| `Snapshot()` | `ProviderSnapshot` | Membership and degradation |
| `Subscribe(buffer int)` | `*Subscription` | Health events |
| `Close()` | none | Join after controllers stop |
| `Done()` | `<-chan struct{}` | Completion broadcast |

`SynchronizationScope` is an interface too. Controllers call it, not
application jobs. Besides `Name()`, `Capabilities()` and `Snapshot()` it has:

| Method | Use |
| --- | --- |
| `Claim(ctx, SynchronizationClaim) (ClaimDecision, error)` | Ask whether one job may start, without waiting for capacity |
| `Release(ctx, GrantedClaim) error` | The job has ended: give back its slot. Spent credits stay spent |
| `Withdraw(ctx, GrantedClaim) error` | The job never started: give back everything, credits included |
| `Notify(changed func()) (stop func())` | Hear when a denied claim may succeed now, or the health has changed |

A claim carries `ID` and `Group` strings, `Limit`, `GlobalConcurrency` and
`Cost` ints, `Per time.Duration`, `Strategy ThroughputStrategy` and
`Epoch uint64` as applicable. A decision has `Granted *GrantedClaim`, or a
denial with `RetryAfter time.Duration`: a wait on the backend's clock, because
instants of two machines cannot be compared. Zero promises a notification
instead. A grant does not expire; the provider keeps it alive.

Claim IDs are unique over all utilities of a process and never used again.
Different processes do use equal ones, so a provider qualifies them with an
identity of its instance that is new after every restart. A notification may
come from inside `Claim`, `Release`, `Withdraw` or `Close`, so hold no lock
there that `changed` needs. `Close` notifies too, before it ends the
subscriptions.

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
cannot coordinate other processes. To rehearse several replicas, `p.Join()`
returns the provider of one more instance with the same limits. Reverse defer
order keeps the provider alive while accepted work drains.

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

### Insist on an exact shared limit

The constructor accepts a loose scope, whose instances can briefly exceed the
limit together. When that is not acceptable, as in these financial lanes,
refuse it yourself. What an accurate scope must be able to do is checked by the
constructor.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func bank(p limitful.SynchronizationProvider) (*limitful.GroupedRateController[string], error) {
	if p.Capabilities().Loose {
		return nil, errors.New("bank needs an exact shared limit")
	}
	return limitful.NewGroupedRateController([]limitful.Group[string]{
		limitful.NewGroup("wire", 4, func(s string) bool { return s == "wire" }, limitful.MaxQueued(40)),
	}, limitful.WithGlobalConcurrency(4), limitful.WithSynchronization(p.Scope("bank")))
}
```

### Write your own provider

`limitfultest/providertest` checks a provider against the contract. It runs the
cases that your `Subject` has controls for: `Join` for several instances,
`Crash` for one that dies, and `Outage` for a lost backend. Without a control
its cases are skipped. Late or repeated requests of your own transport are for
your own tests.

```go
package examples

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest/providertest"
)

func TestProvider(t *testing.T) {
	providertest.TestIn(t, synctest.Test, func(t *testing.T) providertest.Subject {
		p, err := limitful.NewInMemorySynchronization() // yours here
		if err != nil {
			t.Fatal(err)
		}
		return providertest.Subject{
			Provider: p,
			Advance: func(d time.Duration) {
				<-time.After(d)
				synctest.Wait()
			},
		}
	})
}
```

Two building blocks save work. `NewEventSource(id, clock)` implements
`Subscribe`. An `InMemoryScope`, which `InMemorySynchronization.Scope` returns,
enforces this instance's part of a limit during an outage: ask its `ClaimPart`
with the number of instances as the divisor, and `Adopt` the claims your
backend has granted. A part is never less than one slot, so more instances
than slots exceed a limit together.

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithSynchronization` | `SynchronizationScope` | nil | No provider, no membership traffic |
| `NewInMemorySynchronization` options | `...SynchronizationOption` | none | Optional clock |
| Scope name | `string` | required when binding | Shared domain across replicas |
| `Capabilities` | bool fields plus `Mode string` | provider-declared | `Loose`, `Membership`, `HealthAndDegradation`, `AtomicConcurrencyClaim`, `AtomicGroupedClaim`, `AtomicThroughputReservation`, `Leases`, `IdempotentIdentities`, `AuthoritativeTime`, `ConfigurationEpoch` |
| Backend timeout | `time.Duration` | 500 ms | Timeout means outage, not ordinary denial |
| `WithClock` | `Clock` | system | Local scheduling only |

A loose scope needs only `Membership` and `HealthAndDegradation`. An accurate
one also needs what the utility uses:

| Utility | Also needs |
| --- | --- |
| `RateController` | `AtomicConcurrencyClaim`, `Leases`, `IdempotentIdentities` |
| `ThroughputController`, `ThroughputGroup` | `AtomicThroughputReservation`, `AuthoritativeTime`, `IdempotentIdentities`, `ConfigurationEpoch` |
| Grouped and dynamic group controllers | `AtomicGroupedClaim`, `Leases`, `IdempotentIdentities` |

A claim carries a limit or a rate and nothing else, so these are refused with
`ErrInvalidConfig` together with `WithSynchronization`: `WithQuota`,
`WithMinimumStartSpacing`, `WithSmooth` and `WithAdaptive`. A grouping
controller takes the scope itself, not its group policies, and then no group can
have `WithAdaptive`. `ParallelWorkers` refuses `WithSynchronization`, and the
accumulators have no such option: give an accumulator a synchronized controller
through [`WithController`](async-accumulator.md#composition).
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
		log.Warn("local enforcement", "limit_divided_by", s.LimitDivisor)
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

`Snapshot().LiveInstances`, `.Degraded`, `.LimitDivisor` and `.Reconciling`
distinguish local continuation from restored coordination. `LimitDivisor` is
what this instance divides every limit by now: one while each claim is checked
against the whole limit. Observe `Degraded`, `Reconciling` and `Recovered`
transitions, and `Failed` for errors that no caller receives.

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
