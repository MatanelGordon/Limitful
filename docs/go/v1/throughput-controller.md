# ThroughputController

## Quick start

For a vendor allowing 60 starts per minute in fixed windows, choose that
strategy explicitly, and bound how many calls may wait for the next window.
If you only need token pacing, compare `x/time/rate`.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func vendor() (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(60, time.Minute, limitful.FixedWindow(),
		limitful.WithMaxQueued(120))
}
```

## How it behaves

[Throughput](../../utilities/throughput-controller.md) spends credits once at
launch, including failed calls. Fixed windows can burst across a boundary;
sliding windows count the trailing period; a token bucket stores replenished
credits up to its capacity. None limits outstanding callbacks. Smoothing,
minimum spacing and optional quota are **additional** gates, not strategies.

## Recipes

### Charge by export size

Reserve five credits for an expensive report. A cheaper queued item cannot
skip the head merely because it fits.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func exportLedger(ctx context.Context, c *limitful.ThroughputController, send func(context.Context) error) error {
	return c.DoWith(ctx, limitful.JobOptions{Cost: new(5)}, send)
}
```

### Smooth a rolling limit

Avoid a burst when a backlog forms. Missing a scheduled start never creates
a debt of starts to repay on the next tick.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func messages() (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(20, time.Second, limitful.SlidingWindow(),
		limitful.WithMaxQueued(200), limitful.WithSmooth(true),
		limitful.WithMinimumStartSpacing(40*time.Millisecond))
}
```

### Bound bursts and total spend

Use a token bucket with capacity ten, then cap spending independently with
a manual allowance. A depleted manual quota needs an external adjustment;
don't claim to know when it will arrive.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func translations() (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(100, time.Minute, limitful.TokenBucket(10),
		limitful.WithMaxQueued(50), limitful.WithQuota(limitful.ManualQuota(500)),
		limitful.WithQueueWaitTimeout(time.Second))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `limit`, `per` | `int`, `time.Duration` | required | Positive nominal credits and period |
| `strategy` | `ThroughputStrategy` | required | `FixedWindow()`, `SlidingWindow()` or `TokenBucket(capacity int)` |
| `WithSmooth` | `bool` | false | Pace rather than catch up |
| `WithMinimumStartSpacing` | `time.Duration` | absent | Additional launch separation |
| `WithQuota` | `Quota` | absent | `ManualQuota(initial)`, `RefillQuota(capacity, amount, every)` or `ResetQuota(capacity, every)`; counts are int, intervals durations |
| `JobOptions.Cost` | `*int` | nil means 1 | Spent, not held |
| `WithClock`, `WithSynchronization`, `WithObserver` | [shared types](controller.md#common-options-and-defaults) | system, none, none | Time source, coordination, raw events |
| `WithMaxQueued` | `int` | 1024 | Finite backlog ([GO-004](decisions.md#go-004-how-are-settings-validated)) |
| `WithOverflow`, stage options | [shared types](controller.md#common-options-and-defaults) | `Reject`, no waiting timers, no execution timeout | Same queue rules |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | off | Moves the rate below `limit`, which stays [the ceiling](adaptive-capacity-policy.md) |

Owner calls `AdjustQuota(delta int) error` for manual changes. Reject an
invalid adjustment without partial updates. A token bucket and a refilling or
resetting quota start full. Live-update arbitration remains [Undecided](../../utilities/throughput-controller.md#unresolved-design-questions).

## Errors and outcomes

Impossible costs are invalid. Distinguish a provably missed deadline from a
job that entered a queue and then timed out.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func explainExport(err error) error {
	if e, ok := err.(*limitful.Error); ok {
		switch {
		case errors.Is(e, limitful.ErrInvalidJobOptions):
			return fmt.Errorf("check credit cost: %w", e)
		case errors.Is(e, limitful.ErrDeadlineUnreachable):
			return fmt.Errorf("start impossible: %w", e)
		case errors.Is(e, limitful.ErrTimedOut):
			return fmt.Errorf("expired at %s: %w", e.Stage, e)
		}
	}
	return err
}
```

## Cancellation and deadlines

Queued cancellation spends nothing. After launch, caller cancellation
cancels the work's context and refunds nothing. Use [computed estimates](controller.md#admission-without-reservation)
only as advice. A quota with unknown refill may yield no estimate.

## Composition

Retry outside both gates; inside one, later attempts are
[starts this limit does not see](retry-decorator.md#both-orders).
`Retry → throughput → rate → HTTP` doesn't hold
a slot waiting for credits, but spends a credit even if rate admission then
fails. Reversing them can tie up slots waiting for credits. Neither nesting
promises atomic admission or exact wire timing.

Here the outer budget counts attempts at admission to the connection pool.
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

func read(ctx context.Context, pace *limitful.ThroughputController, pool *limitful.RateController, get func(context.Context) error, unavailable error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return pace.Do(a, func(work context.Context) error {
			return pool.Do(work, get)
		})
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second),
		limitful.WithShouldRetry(func(err error) bool {
			return errors.Is(err, limitful.ErrQueueFull) || errors.Is(err, unavailable)
		}))
}
```

The outer function is already running during inner admission. Its context
reaches the inner gate, so the caller's cancellation or the outer execution
timeout also removes a job queued there.

## Observability

`Snapshot().QueuedCost` distinguishes a large export from a small one.
Watch `CreditsSpent`, `EligibilityDelayed` and `QuotaAdjusted` via
[events](observability.md).

## Testing

With a full-period sliding window, a second immediate launch cannot fit.
Check the deadline proof without advancing a real clock.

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

func TestSecondExport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewThroughputController(1, time.Minute, limitful.SlidingWindow(),
			limitful.WithMaxQueued(1))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		send := func(context.Context) error { return nil }
		if err := c.Do(t.Context(), send); err != nil {
			t.Fatal(err)
		}
		err = c.DoWith(t.Context(), limitful.JobOptions{Deadline: time.Now().Add(time.Second)}, send)
		if !errors.Is(err, limitful.ErrDeadlineUnreachable) {
			t.Fatalf("expected deadline refusal, got %v", err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Strategy union | Typed options | [Positional strategy and typed options](decisions.md#go-004-how-are-settings-validated) |
| Wrapped promise | `RunAsync` or `Wrap` | [Call or Do](decisions.md#go-001-how-do-i-run-a-job) |
