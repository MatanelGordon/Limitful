# DynamicGroupController

## Quick start

For runtime tenants, specify a selector, configuration function, idle TTL and
finite active-key cap. This example allows two simultaneous jobs and 20
queued jobs per tenant. Every child needs `WithMaxQueued` while the portable
default is [Undecided](../../utilities/dynamic-group-controller-draft.md#open-items)
([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func tenants() (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	configure := func(string) limitful.GroupConfig {
		return limitful.ConcurrencyGroup(2, limitful.WithMaxQueued(20))
	}
	return limitful.NewDynamicGroupController(key, configure, time.Minute, 100)
}
```

## How it behaves

`For(input)` borrows a `*GroupGate`, a `JobController` that `Call`, `CallWith`
and `Wrap` accept; submission derives a comparable key and
creates a child only if needed. `ConcurrencyGroup` omits the period;
`ThroughputGroup` supplies a positive period and a mandatory strategy (D-230).
[Idle eviction](../../utilities/dynamic-group-controller-draft.md)
is lazy on access and existing samples; it never discards pending or active work.
No dedicated polling loop. Close the owner to close all children.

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
	return limitful.NewDynamicGroupController(strings.ToLower, func(string) limitful.GroupConfig {
		return limitful.ConcurrencyGroup(2, limitful.WithMaxQueued(8))
	}, 10*time.Minute, 100, limitful.WithGlobalConcurrency(24))
}
```

### Choose the policy by contract

The bulk contract permits 50 launches per minute. Other accounts get
concurrency limits. Keep configuration local and cheap, not a database call.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func plan(tenant string) limitful.GroupConfig {
	if tenant == "bulk" {
		return limitful.ThroughputGroup(50, time.Minute, limitful.SlidingWindow(),
			limitful.WithMaxQueued(100), limitful.WithSmooth(true))
	}
	return limitful.ConcurrencyGroup(3, limitful.WithMaxQueued(30))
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
	configure := func(int) limitful.GroupConfig {
		return limitful.ConcurrencyGroup(1, limitful.WithMaxQueued(5))
	}
	return limitful.NewDynamicGroupController(key, configure, time.Hour, 500,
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
| `configureGroup` | `func(K) GroupConfig` | required | Validated on creation |
| `idleTimeToLive`, `maxActiveGroups` | `time.Duration`, `int` | required | Positive and finite |
| Constructor options | `...DynamicOption` | none | Owner settings |
| `WithGlobalConcurrency` | `int` | absent | Across both kinds of child |
| `ConcurrencyGroup` | `limit int, ...RateOption` | no period | Rate child including worker sampling |
| `ThroughputGroup` | `limit int, per time.Duration, strategy ThroughputStrategy, ...ThroughputOption` | required values, [common defaults](controller.md#common-options-and-defaults) | Configures a paced child |
| Child `WithMaxQueued` | `int` | **required** while [Undecided](../../utilities/dynamic-group-controller-draft.md#open-items) | Per-key backlog. A child without it fails its first submission with `ErrGroupResolutionFailed` wrapping `ErrInvalidConfig`, so cover each policy branch with one submission in a test |
| `WithClock`, `WithSynchronization` | `Clock`, `SynchronizationScope` | system, none | Child may override clock; per-key distributed scope layout [Undecided](../../utilities/dynamic-group-controller-draft.md#open-items) |
| `WithObserver` | `func(Event)` | none | One observer for every child; events carry `Group` |

TTL origin, tie-breaking among idle keys and live reconfiguration are
[Undecided](../../utilities/dynamic-group-controller-draft.md#open-items).
Do not rely on eviction to reset usage or on local TTL to enforce a global quota.

## Errors and outcomes

Capacity pressure and invalid tenant configuration deserve different responses.
The returned error still identifies the original cause.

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

Each child uses [controller stages](controller.md). An executing callback
continues to pin its key after caller cancellation. Closing with `Drain` waits
for all children; `CancelPending` cancels only queued jobs.

## Composition

Wrap `c.For(tenant).Do` in [Retry](retry-decorator.md); don't retain a
child across attempts. `WithGlobalConcurrency` bounds in-flight work, not total
queued jobs. Prefer [static groups](grouped-rate-controller.md) for fixed tiers.

For a customer with **both** a periodic allowance and a concurrency ceiling,
borrow two owners. The non-atomic [nesting trade-off](throughput-controller.md#composition)
still applies. Each read starts a new admission chain.
An inner refusal is the outer callback's error, so it returns from the outer
`Do` as `*TaskError{Err: *limitful.Error}`: classify nested results with
`errors.Is`, never a type switch, and give the retry an explicit predicate
so an inner `ErrQueueFull` is retried only if you mean it
([nested gates](controller.md#recognize-the-source-before-the-cause)).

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

Read `Snapshot().ActiveGroups` and `.InFlight`; `GroupCreated`, `GroupEvicted`
and `GroupCapacityReached` show churn. Raw keys are not safe metric labels.

## Testing

With a one-key cap and no time passing between submission and completion,
either proposed TTL origin permits reuse after two minutes of virtual time.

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
		configure := func(int) limitful.GroupConfig {
			return limitful.ConcurrencyGroup(1, limitful.WithMaxQueued(1))
		}
		c, err := limitful.NewDynamicGroupController(key, configure, time.Minute, 1)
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
| Per-key union | Single-policy proposal | [Typed selector plus validated config](decisions.md#go-004-how-are-settings-validated) |
| `wrap` | Controller / limiter | [Borrowed view of one owner](decisions.md#go-002-who-owns-the-budget) |
