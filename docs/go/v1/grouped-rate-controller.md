# GroupedRateController

## Quick start

Configure a fixed set of billing lanes once. Each `Group[I]` has a name,
a positive concurrency, a queue bound and a pure predicate over the routing
input. `MaxQueued` is required while the portable default is
[Undecided](../../utilities/grouped-rate-controller.md#defaults)
([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func lanes() (*limitful.GroupedRateController[string], error) {
	return limitful.NewGroupedRateController([]limitful.Group[string]{
		{Name: "card", Concurrency: 6, MaxQueued: 200, Match: func(s string) bool { return s == "card" }},
		{Name: "bank", Concurrency: 2, MaxQueued: 50, Match: func(s string) bool { return s == "bank" }},
	})
}
```

## How it behaves

`For(input)` returns a borrowed `*GroupGate` with `Do` and `DoWith`. Routing
is evaluated at submission. Use disjoint predicates: overlap precedence is
[Undecided](../../utilities/grouped-rate-controller.md#open-items). With a
global ceiling the longest-waiting **eligible** job wins; a full group
doesn't block an eligible sibling. Acquire group and global slots together.

## Recipes

### Run a payment

Choose the lane from routing data. The payment payload can stay in a closure.
`For` returns a `*GroupGate`, which is a `Controller` and a `JobController`,
so `Call` and `CallWith` work through a lane exactly as through any gate.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func pay(ctx context.Context, c *limitful.GroupedRateController[string], method string, charge func(context.Context) error) error {
	return c.For(method).Do(ctx, charge)
}

func authorize(ctx context.Context, c *limitful.GroupedRateController[string], method, orderID string, auth func(context.Context, string) (string, error)) (string, error) {
	job := limitful.JobOptions{ID: "auth-" + orderID}
	return limitful.CallWith(ctx, c.For(method), job, func(work context.Context) (string, error) {
		return auth(work, orderID)
	})
}
```

### Share connections without reserving them

`express` may occupy six connections but is never guaranteed six. Route
unmatched traffic to the named `standard` group instead of rejecting it.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func shipping() (*limitful.GroupedRateController[string], error) {
	groups := []limitful.Group[string]{
		{Name: "express", Concurrency: 6, MaxQueued: 60, Match: func(s string) bool { return s == "express" }},
		{Name: "standard", Concurrency: 4, MaxQueued: 400, Match: func(s string) bool { return s == "standard" }},
	}
	return limitful.NewGroupedRateController(groups,
		limitful.WithGlobalConcurrency(8), limitful.WithDefaultGroup("standard"))
}
```

### Give one tier a smaller backlog

Set the bound on the group, not on a second controller that could consume
the same connections independently. Per-group timers go in `Options`.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func previews() (*limitful.GroupedRateController[bool], error) {
	return limitful.NewGroupedRateController([]limitful.Group[bool]{
		{Name: "preview", Concurrency: 1, MaxQueued: 4, Match: func(test bool) bool { return test },
			Options: []limitful.GroupOption{limitful.WithQueueWaitTimeout(time.Second)}},
		{Name: "live", Concurrency: 8, MaxQueued: 500, Match: func(test bool) bool { return !test }},
	})
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `groups` | `[]Group[I]` | required | Static, distinct `Name string`, `Concurrency int`, `Match func(I) bool` |
| `Group.MaxQueued` | `int` | **required** while [Undecided](../../utilities/grouped-rate-controller.md#defaults) | Positive, finite backlog for that group; zero fails `New` with `ErrInvalidConfig` |
| `Options` | `[]GroupOption` | [rate defaults](rate-controller.md#options-and-defaults) | Per-group overflow, timers and sampling; clock, observation and coordination belong to owner |
| Constructor options | `...GroupedOption` | none | Owner settings below |
| `WithGlobalConcurrency` | `int` | absent | Optional hard ceiling, no reserved shares |
| `WithDefaultGroup` | `string` | absent | Name of an existing fallback group |
| `WithClock`, `WithSynchronization` | `Clock`, `SynchronizationScope` | system, none | Shared time and joint claims |
| `WithObserver` | `func(Event)` | none | Synchronous, lossless [raw events](observability.md) for this owner |
| Queue scope | implementation | [Undecided](../../utilities/grouped-rate-controller.md#defaults) | One finite queue per group, rejection by default |

## Errors and outcomes

Tell unknown routes from broken predicates. Other [controller errors](controller.md)
pass through; an unmatched job never runs.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func routingError(err error) error {
	if e, ok := err.(*limitful.Error); ok {
		switch {
		case errors.Is(e, limitful.ErrUnmatchedGroup):
			return fmt.Errorf("unsupported billing route: %w", e)
		case errors.Is(e, limitful.ErrGroupMatcherFailed):
			return fmt.Errorf("inspect routing predicate: %w", e)
		}
	}
	return err
}
```

## Cancellation and deadlines

Remove an expired waiter from arbitration. Once started, neither caller
cancellation nor `Close(CancelPending)` releases either slot early. The owner
closes all lanes; `For` is not another lifetime.

## Composition

Put [Retry](retry-decorator.md) around `c.For(method).Do` on each attempt.
For batched payments, group before batching if a batch must never mix lanes.
Use [dynamic grouping](dynamic-group-controller.md) for unknown keys instead.

Re-evaluate routing on every idempotent lookup, not just the first.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func reconcile(ctx context.Context, c *limitful.GroupedRateController[string], read func(context.Context) error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.For("bank").Do(a, read)
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
}
```

## Observability

`Snapshot().InFlight` is global; `Snapshot().Groups[name].InFlight` and
`.Allocation` are detached group counters. `ItemComplete` includes `Group`.

## Testing

A cancelled request must not reach the matched payment callback.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
)

func TestCancelledLane(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewGroupedRateController([]limitful.Group[string]{
			{Name: "bank", Concurrency: 1, MaxQueued: 1, Match: func(s string) bool { return s == "bank" }},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		called := false
		err = c.For("bank").Do(ctx, func(context.Context) error {
			called = true
			return nil
		})
		if called || !errors.Is(err, limitful.ErrCancelled) {
			t.Fatalf("called=%v err=%v", called, err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Group record and selector | Enum and typed routing | [Generic predicates and `For` input](decisions.md#go-003-what-is-application-input) |
| Wrapped tasks | Two roles | [One shared owner](decisions.md#go-002-who-owns-the-budget) |
