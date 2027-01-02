# DynamicGroupController

## Quick start

For runtime tenants, give a selector, the policy every tenant gets, an idle
TTL and a finite active-key cap. This example allows two simultaneous jobs and
20 queued jobs per tenant. The per-tenant queue bound is required, because the
key cap multiplies it, and it is labelled, because two bare numbers swap
silently ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound),
[D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn)). When tenants need
different policies, [compute each one](#choose-the-policy-by-contract) with
`NewDynamicGroupControllerFunc` ([GO-020](decisions.md#go-020-how-is-a-dynamic-groups-policy-given)).

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func tenants() (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	return limitful.NewDynamicGroupController(key,
		limitful.ConcurrencyGroup(2, limitful.MaxQueued(20)), time.Minute, 100)
}
```

## How it behaves

`For(input)` borrows a `*GroupGate`, a `JobController` that `Call`, `CallWith`
and `Wrap` accept; submission derives a comparable key and
creates a child only if needed. `NewDynamicGroupController` gives every key
the same `GroupConfig`, validated when `New` runs;
`NewDynamicGroupControllerFunc` takes a `func(K) GroupConfig` and validates
each key's result when that key's child is created. Both return the same
controller, take the same options and behave the same
([GO-020](decisions.md#go-020-how-is-a-dynamic-groups-policy-given)).
`ConcurrencyGroup` omits the period;
`ThroughputGroup` supplies a positive period and a mandatory strategy (D-230).

**Eviction.** A key's idle time starts when its last queued or running job has
ended, and starts over with every job for the key, also a refused one. After
`idleTimeToLive` the key may go, the next time any job is submitted: nothing
runs in the background for an idle key. A key whose group has `WithSample`
goes instead of its next sample, and one with `WithAdaptive` may also go at an
evaluation of its policy. A key with work is never evicted. A throughput key
also stays while its past starts still count against its limit, so leaving and
coming back buys no fresh allowance.

An [adaptive](adaptive-capacity-policy.md#groups) key whose policy is still
moving its limit stays too, for up to five minutes beyond its idle time: a key
comes back with the normal limit, so removing it would undo a reduction that
the policy is still working back from. A limit that has settled low does not
keep its key, and a policy that never settles or never returns cannot keep one
longer than that. When all `maxActiveGroups` keys are in
use or not idle long enough, a job for a new key gets `ErrGroupCapacityReached`.
Close the owner to close all children.

## Recipes

### Limit aggregate exposure

At two slots each, 100 tenants can occupy 200 slots. A shared ceiling of
24 protects the database. Normalize only if tenant IDs really are case-insensitive.

```go
package examples

import (
	"strings"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func databaseTenants() (*limitful.DynamicGroupController[string, string], error) {
	return limitful.NewDynamicGroupController(strings.ToLower,
		limitful.ConcurrencyGroup(2, limitful.MaxQueued(8)), 10*time.Minute, 100,
		limitful.WithGlobalConcurrency(24))
}
```

### Choose the policy by contract

The bulk contract permits 50 launches per minute. Other accounts get
concurrency limits. When the policy depends on the key, switch to
`NewDynamicGroupControllerFunc` and pass a function instead of one value;
the selector, options and submission stay the same. Keep the function local
and cheap, not a database call: it runs when a key's child is created.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func plan(tenant string) limitful.GroupConfig {
	if tenant == "bulk" {
		return limitful.ThroughputGroup(50, time.Minute, limitful.SlidingWindow(), limitful.MaxQueued(100),
			limitful.WithSmooth(true))
	}
	return limitful.ConcurrencyGroup(3, limitful.MaxQueued(30))
}

func contracts() (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	return limitful.NewDynamicGroupControllerFunc(key, plan, 10*time.Minute, 1000)
}
```

### Observe refusals without tenant labels

Count capacity failures across tenants. The owner emits lifecycle events, so
there is no need to attach an observer per key.

```go
package examples

import (
	"log/slog"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func uploads(log *slog.Logger) (*limitful.DynamicGroupController[int, int], error) {
	key := func(id int) int { return id }
	return limitful.NewDynamicGroupController(key,
		limitful.ConcurrencyGroup(1, limitful.MaxQueued(5)), time.Hour, 500,
		limitful.WithGlobalConcurrency(32), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.GroupCapacityReached {
				log.Warn("upload tenant capacity exhausted")
			}
		}))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `groupBy` | `func(I) K` | required | Pure selector, `K comparable` |
| `group` (`NewDynamicGroupController`) | `GroupConfig` | required | The policy for every key; validated by `New` |
| `configureGroup` (`NewDynamicGroupControllerFunc`) | `func(K) GroupConfig` | required | The policy per key; each result validated when that key's child is created, and again when an evicted key returns. The key's other jobs wait for it. It must not use the controller |
| `idleTimeToLive`, `maxActiveGroups` | `time.Duration`, `int` | required | Positive and finite |
| Constructor options | `...DynamicOption` | none | Owner settings |
| `WithGlobalConcurrency` | `int` | absent | Across both kinds of child. `Warnings() []ConfigWarning` reports a `group` limit above it; the policies of `configureGroup` are not known there |
| `ConcurrencyGroup` | `limit int, maxQueued QueueBound, ...RateOption` | no period | Rate child including worker sampling and [adaptation](adaptive-capacity-policy.md#groups) |
| `ThroughputGroup` | `limit int, per time.Duration, strategy ThroughputStrategy, maxQueued QueueBound, ...ThroughputOption` | required values, [common defaults](controller.md#common-options-and-defaults) | Configures a paced child, which can [adapt](adaptive-capacity-policy.md#groups) too. `ManualQuota` is invalid, because nothing could refill it |
| `MaxQueued(n)` of a child | `QueueBound` | required | Per-key backlog. Leaving it out, passing a bare number or swapping it with the limit does not compile; a zero `QueueBound{}` is invalid. A `WithMaxQueued` among a child's options contradicts it and is invalid, as are `WithObserver` and `WithGracefulShutdownPeriod`, which belong to the owner. An invalid `group` makes `New` return `ErrInvalidConfig`; an invalid `configureGroup` result fails that key's first submission with `ErrGroupResolutionFailed` wrapping `ErrInvalidConfig`, so cover each policy branch with one submission in a test |
| `WithGracefulShutdownPeriod` | `time.Duration` | none | One period for every child, counted from the owner's first [`Close`](controller.md#shutdown) |
| `WithClock`, `WithSynchronization` | `Clock`, `SynchronizationScope` | system, none | Child may override clock; per-key distributed scope layout [Undecided](../../utilities/dynamic-group-controller-draft.md#open-items) |
| `WithObserver` | `func(Event)` | none | One observer for every child; events carry `Group` |

Which of several idle keys goes first, and changing a live key's policy, are
[open](../../utilities/dynamic-group-controller-draft.md#open-items).

## Errors and outcomes

Capacity pressure and invalid tenant configuration deserve different responses.
`ErrGroupResolutionFailed` also covers a selector or a policy function that
panics, and a key that is not equal to itself, such as a NaN.

```go
package examples

import (
	"context"
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func send(ctx context.Context, c *limitful.DynamicGroupController[string, string], tenant string, upload func(context.Context) error) error {
	err := c.For(tenant).Do(ctx, upload)
	if e, ok := err.(*limitful.Error); ok {
		switch {
		case errors.Is(e, limitful.ErrGroupCapacityReached):
			return fmt.Errorf("no idle tenant to evict: %w", e)
		case errors.Is(e, limitful.ErrGroupResolutionFailed):
			return fmt.Errorf("check tenant policy: %w", e)
		}
	}
	return err
}
```

## Cancellation and deadlines

Each child uses [controller stages](controller.md#who-stops-what). A function
that is still running pins its key, also after its caller has left. `Close`
on the owner follows the [shutdown table](controller.md#shutdown) for all
children together.

## Composition

Wrap `c.For(tenant).Do` in [Retry](retry-decorator.md); don't retain a
child across attempts. `WithGlobalConcurrency` bounds in-flight work, not total
queued jobs. Prefer [static groups](grouped-rate-controller.md) for fixed tiers.

For a customer with **both** a periodic allowance and a concurrency ceiling,
borrow two owners. The non-atomic [nesting trade-off](throughput-controller.md#composition)
still applies. Each read starts a new admission chain.
An inner refusal is the outer callback's error, so it returns from the outer
`Do` as `*TaskError{Err: *limitful.Error}`: classify nested results with
`errors.Is`, never a type switch
([nested gates](controller.md#recognize-the-source-before-the-cause)). Retry
does not repeat an inner `ErrQueueFull` by default; this predicate opts in.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func lookup(ctx context.Context, pace, slots *limitful.DynamicGroupController[string, string], tenant string, get func(context.Context) error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return pace.For(tenant).Do(a, func(work context.Context) error {
			return slots.For(tenant).Do(work, get)
		})
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second),
		limitful.WithShouldRetry(func(err error) bool { return errors.Is(err, limitful.ErrQueueFull) }))
}
```

## Observability

`Snapshot()` costs the same for any number of keys, so it lists none. Read
`InFlight` and `Queued` for all keys together, `ActiveGroups` and
`PeakActiveGroups` against the cap, and `EvictedGroups` and `RefusedJobs` for
churn. `MaxInFlight` is the most jobs that can run at once, and `Bound` says why:
the configured ceiling, the sum of the present keys' limits, or `Unbounded` when a
throughput key exists without a ceiling.

`GroupCreated` (its `Reason` is `concurrency` or `throughput`), `GroupEvicted` and
`GroupCapacityReached` report each change. An adaptive group's
`CapacityChanged` and `CapacityRejected` events carry its `Group`, which is the
only place a single key's limit shows. Raw keys are not safe metric labels.

## Testing

With a one-key cap a second key is refused until the first has been idle for the
TTL.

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

func TestTenantExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := func(id int) int { return id }
		c, err := limitful.NewDynamicGroupController(key,
			limitful.ConcurrencyGroup(1, limitful.MaxQueued(1)), time.Minute, 1)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		run := func(context.Context) error { return nil }
		if err := c.For(1).Do(t.Context(), run); err != nil {
			t.Fatal(err)
		}
		if err := c.For(2).Do(t.Context(), run); !errors.Is(err, limitful.ErrGroupCapacityReached) {
			t.Fatalf("expected refusal, got %v", err)
		}
		<-time.After(2 * time.Minute)
		if err := c.For(2).Do(t.Context(), run); err != nil {
			t.Fatal(err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Per-key union | Single-policy proposal | [Typed selector plus validated config](decisions.md#go-004-how-are-settings-validated): one `GroupConfig` for every key, or a per-key function through `NewDynamicGroupControllerFunc` ([GO-020](decisions.md#go-020-how-is-a-dynamic-groups-policy-given)) |
| `wrap` | Controller / limiter | [Borrowed view of one owner](decisions.md#go-002-who-owns-the-budget) |
