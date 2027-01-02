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

With [`WithSynchronization`](synchronization-provider.md#how-it-behaves), all
instances on the same scope share the rate, and every start waits for the
scope's answer. `EstimatedStartAt` then reports nothing. A cheaper job behind
the front one may then start first, and the queue
[can hold more than its bound](synchronization-provider.md#how-it-behaves).

A sliding window is exact for 1024 distinct start times per period. A busier one
may delay a job by up to 1/1024 of the period, and never starts one early.
`ThroughputStrategy` has `Kind()`, which returns `FixedWindowKind`,
`SlidingWindowKind` or `TokenBucketKind`, and `Capacity()`, for a
[synchronization provider](synchronization-provider.md) that must apply it.

A call counts from the moment the controller starts it, just before your function
runs, not when it reaches the dependency. A busy machine or a slow network can
delay one call more than the next, so calls may arrive closer together than they
started. Leave some room below a partner's strict limit.

## Recipes

### Charge by export size

Reserve five credits for an expensive report. A cheaper queued item cannot
skip the head merely because it fits, except with
[`WithSynchronization`](synchronization-provider.md#how-it-behaves).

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

Avoid a burst when a backlog forms. After a start that costs `cost` credits the
next one waits `cost` × `per` / `limit`, counted from when the job really
started, so lost time is never caught up.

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
a manual allowance. A depleted manual quota needs `AdjustQuota`, also during a
drain: `Close(Drain)` waits for it when queued jobs lack credits.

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
| `WithSmooth` | `bool` | false | Pace rather than catch up. Like the next two options, refused together with [`WithSynchronization`](synchronization-provider.md#options-and-defaults) |
| `WithMinimumStartSpacing` | `time.Duration` | absent | Additional launch separation |
| `WithQuota` | `Quota` | absent | `ManualQuota(initial)`, `RefillQuota(capacity, amount, every)` or `ResetQuota(capacity, every)`; counts are int, intervals durations |
| `JobOptions.Cost` | `*int` | nil means 1 | Spent, not held |
| `WithClock`, `WithSynchronization`, `WithObserver` | [shared types](controller.md#common-options-and-defaults) | system, none, none | Time source, coordination, raw events |
| `WithMaxQueued` | `int` | 1024 | Finite backlog ([GO-004](decisions.md#go-004-how-are-settings-validated)) |
| `WithOverflow`, stage options | [shared types](controller.md#common-options-and-defaults) | `Reject`, no waiting timers, no execution timeout | Same queue rules |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | off | Moves the rate below `limit`, which stays [the ceiling](adaptive-capacity-policy.md). See [what a moved limit means for a rate](adaptive-capacity-policy.md#what-a-moved-limit-means-for-a-rate) |

A token bucket and every quota start full. `AdjustQuota(delta int) error` adds
credits, or takes them away, and starts the queued jobs that this allows:

- A manual quota has no upper bound: the balance may exceed the initial number,
  and a job that costs more than the balance queues until you add credits. A
  refilling or resetting quota stops at its capacity, and what does not fit is
  lost without an error. The `Previous` and `Current` of `QuotaAdjusted` tell
  how much was added.
- Taking away more than the balance changes nothing and returns
  `ErrInvalidConfig`. So does a controller without a quota.
- It works during a drain, and returns `ErrClosed` after the shutdown.

## Errors and outcomes

A cost that could never be available at once returns `ErrInvalidJobOptions`.
Distinguish a provably missed deadline from a job that entered a queue and then
timed out. At submission `ErrDeadlineUnreachable` counts the strategy, smoothing
and spacing, but not queued jobs, which may be cancelled, or the quota, which you
may raise.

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
`.CreditsLeft` is the highest cost that the strategy and the quota cover now,
and `.QuotaBalance` is the balance of the quota, or zero without one.

Watch `CreditsSpent`, `EligibilityDelayed` and `QuotaAdjusted` via
[events](observability.md). The events of jobs that start at once may arrive
in any order, so feed a gauge from the snapshot, not from the last event.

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
