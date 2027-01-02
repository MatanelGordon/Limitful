# RateController

## Quick start

Create one gate per database pool: eight queries at once, and at most 100
more waiting in a bounded queue. Without `WithMaxQueued` the bound is 1024
([GO-004](decisions.md#go-004-how-are-settings-validated)). The caller owns
the returned pointer; defer `c.Close(limitful.Drain)` there, not inside each request.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func databaseGate() (*limitful.RateController, error) {
	return limitful.NewRateController(8, limitful.WithMaxQueued(100))
}
```

## How it behaves

Use a semaphore for fixed permits alone. Use [RateController](../../utilities/rate-controller.md)
when you also need a bounded, removable queue, stage errors or coordinated
slots. The ninth concurrent call queues if there is space. Finishing a call
returns its slot. Nothing here spaces starts or repeats a failed call.

## Recipes

### Bind a read once

Pass this function to handlers. Each call shares the original gate even
though the handlers don't import Limitful.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func priceReader(c *limitful.RateController, read func(context.Context, string) (int, error)) func(context.Context, string) (int, error) {
	return limitful.Wrap(c, read)
}
```

### Bound the waiting room

At most 32 jobs can be queued and eight more can wait for space. A ninth
waiter is rejected. The outside wait ends after 50 ms even if space never opens.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func checkoutGate() (*limitful.RateController, error) {
	return limitful.NewRateController(4,
		limitful.WithMaxQueued(32),
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(8),
		limitful.WithPreAdmissionTimeout(50*time.Millisecond),
		limitful.WithExecutionTimeout(2*time.Second))
}
```

### Give a report a start deadline

`Deadline` is not a prediction about when another report finishes. The
controller checks it again before starting the query.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func report(ctx context.Context, c *limitful.RateController, query func(context.Context) error) error {
	job := limitful.JobOptions{ID: "daily-sales", Deadline: time.Now().Add(time.Second)}
	return c.DoWith(ctx, job, query)
}
```

## Options and defaults

See [common options](controller.md#common-options-and-defaults) for clock,
overflow, adaptive policy, synchronization and observer settings.

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `concurrency` | `int` | required | Positive hard ceiling |
| `WithMaxQueued` | `int` | 1024 | Finite backlog; zero or negative fails `New` with `ErrInvalidConfig`. [How to size it](controller.md#sizing-the-bounds). With `WithSynchronization` the queue [can hold more](synchronization-provider.md#how-it-behaves), up to `concurrency` |
| `WithOverflow`, `WithMaxWaiting` | `Overflow`, `int` | `Reject`, absent | Optional bounded `Wait` |
| `WithPreAdmissionTimeout`, `WithQueueWaitTimeout` | `time.Duration` | absent | Separate waits |
| `WithExecutionTimeout` | `time.Duration` | none | Cancels the work's context |
| `WithSample` | `func(context.Context, WorkerSnapshot) (int, error)` | fixed allocation from N | Divide, never raise N |
| `WithSampleInterval`, `WithMaxScalingDelta` | `time.Duration`, `int` | 1 second, 1 | Sample cadence and change bound |
| `JobOptions.Cost` | `*int` | nil | Explicit cost is unsupported, even one |

## Errors and outcomes

Reject pressure at the edge. Preserve the original failure for diagnosis;
never equate a database error with a full queue.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func classifyWrite(err error) error {
	if e, ok := err.(*limitful.Error); ok {
		switch {
		case errors.Is(e, limitful.ErrQueueFull), errors.Is(e, limitful.ErrWaitingRoomFull):
			return fmt.Errorf("shed write load: %w", e)
		case errors.Is(e, limitful.ErrInvalidJobOptions):
			return fmt.Errorf("check job cost: %w", e)
		}
	}
	return err
}
```

## Cancellation and deadlines

[Stage rules](controller.md#recognize-the-source-before-the-cause) apply.
Cancelling queued work frees space permanently. Cancelling running work
cancels its context and returns to the caller at once, while the write may
still happen. Do not resubmit blindly. The [shutdown table](controller.md#shutdown)
says what `Close` does to each job.

## Composition

Use [Retry outside Do](retry-decorator.md) so a delay occupies no slot.
Inject the gate into an [accumulator](async-accumulator.md) to count SQL
transactions, not pending rows. A [throughput gate](throughput-controller.md)
controls starts instead; nested gates do not acquire atomically.

Here the cache refresh is idempotent. Each attempt reacquires a slot.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func refresh(ctx context.Context, c *limitful.RateController, load func(context.Context) error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.Do(a, load)
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
}
```

## Observability

`c.Snapshot().InFlight`, `.Queued` and `.Waiting` distinguish busy work
from both waiting stages. `ItemComplete` includes failures and cancellations.
See [subscription ownership](observability.md).

## Testing

Inside fake time, a running query waits for its own execution signal. Even
if it returns a context error, the caller sees the timer category.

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

func TestQueryLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1),
			limitful.WithExecutionTimeout(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		err = c.Do(t.Context(), func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		if !errors.Is(err, limitful.ErrTimedOut) {
			t.Fatalf("expected execution timeout, got %v", err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Wrap first | Controller or limiter | [One gate, direct or wrapped](decisions.md#go-002-who-owns-the-budget) |
| AbortSignal | Separate tokens | [Work context derived from the caller's](decisions.md#go-007-whose-context-runs-the-work) |
