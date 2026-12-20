# ParallelWorkers

## Quick start

If four consumers can simply range over an input channel, use the
[fixed loop](decisions.md#go-011-does-go-need-parallelworkers). When the count
must change, give `ParallelWorkers` one recurring, paced function.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func indexers(poll func(context.Context) error) (*limitful.ParallelWorkers, error) {
	return limitful.NewParallelWorkers(poll, 8)
}
```

## How it behaves

`Run(ctx) error` blocks until stopped. A worker repeatedly fetches its own
input; there is no submission queue. [Worker lifecycle](../../utilities/parallel-workers.md)
prevents overlapping samples and skips sampling during count transitions.
Bad, missing, failed or timed-out samples hold the current count. Scaling
down finishes the current call; scaling back up creates fresh workers.

## Recipes

### Run four independent pollers

Set equal bounds for a known count. The supplied long poll must return
eventually, even when the broker is idle.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func consume(ctx context.Context, poll func(context.Context) error) error {
	w, err := limitful.NewParallelWorkers(poll, 4, limitful.WithMinWorkers(4))
	if err != nil {
		return err
	}
	return w.Run(ctx)
}
```

### Sample a cached backlog

An atomic read avoids a network round trip inside the policy. Desired count
ten does not mean ten workers start in a single sample.

```go
package examples

import (
	"context"
	"sync/atomic"

	"github.com/MatanelGordon/Limitful/go"
)

func scale(poll func(context.Context) error, depth *atomic.Int64) (*limitful.ParallelWorkers, error) {
	return limitful.NewParallelWorkers(poll, 10, limitful.WithMaxScalingDelta(2),
		limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
			if depth.Load() > 500 {
				return 10, nil
			}
			return 2, nil
		}))
}
```

### Scale consumers of a channel

When the work arrives on a channel, each invocation receives one job and
returns. The channel's capacity is the backpressure: a producer blocks when
every running worker is busy. The sampler resizes the pool from the channel's
backlog; a retiring worker finishes the job it took before it stops, so no
received job is abandoned. When the producer closes the channel, the
worker that notices cancels the `Run` context, so the pool stops after the
jobs already taken.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func resizeEmails(ctx context.Context, jobs <-chan string, send func(context.Context, string) error) error {
	running, inputClosed := context.WithCancel(ctx)
	defer inputClosed()
	work := func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return nil
		case to, ok := <-jobs:
			if !ok {
				inputClosed() // the producer is done: stop after the jobs already taken
				return nil
			}
			return send(ctx, to)
		}
	}
	w, err := limitful.NewParallelWorkers(work, 16, limitful.WithMinWorkers(2),
		limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
			return 2 + len(jobs)/50, nil // clamped to [2, 16]
		}))
	if err != nil {
		return err
	}
	err = w.Run(running)
	if ctx.Err() == nil && running.Err() != nil {
		return nil // stopped because the input closed, not because the caller left
	}
	return err
}
```

### Share a vendor gate

The owner keeps the throughput gate open until `Run` returns. Configure
bounded queue and execution waits so the last poll can finish during drain.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func refresh(paced *limitful.ThroughputController, syncPage func(context.Context) error) (*limitful.ParallelWorkers, error) {
	return limitful.NewParallelWorkers(func(ctx context.Context) error {
		return paced.Do(ctx, syncPage)
	}, 3)
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `work`, `maxWorkers` | `func(context.Context) error`, `int` | required | Recurring body, finite upper bound |
| `WithMinWorkers` | `int` | 1 | Lower bound |
| Constructor options | `...WorkerOption` | none | Optional worker settings |
| `WithSample` | `func(context.Context, WorkerSnapshot) (int, error)` | absent | Fixed without sampling |
| `WithSampleInterval` | `time.Duration` | 1 second | Sampling period |
| `WithSamplerTimeout` | `time.Duration` | sample interval | Discard late sample |
| `WithStartupSampling` | `StartupSampling` | `SamplingImmediate` | `SamplingDeferred` waits a period |
| `WithMaxScalingDelta` | `int` | 1 | Changes per sample |
| `WithClock`, `WithSynchronization`, `WithAdaptive` | `Clock`, `SynchronizationScope`, `AdaptiveCapacityPolicy` | system, none, off | Public seams |
| `WithObserver` | `func(Event)` | none | Synchronous, lossless [raw events](observability.md) for this owner |

## Errors and outcomes

`Run` reports lifecycle errors, not individual work failures. The loop
reports callback failures and recovered panics, then continues. Log via the
observer, and handle construction and shutdown separately.

```go
package examples

import (
	"context"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func watch(ctx context.Context, log *slog.Logger, poll func(context.Context) error) error {
	w, err := limitful.NewParallelWorkers(poll, 3, limitful.WithObserver(func(e limitful.Event) {
		if e.Err != nil {
			log.Error("poll or sample failed", "kind", e.Kind, "error", e.Err)
		}
	}))
	if err != nil {
		return err
	}
	return w.Run(ctx)
}
```

## Cancellation and deadlines

Cancelling `Run` requests graceful stop, not mid-invocation cancellation.
Return `ctx.Err()` after joining on caller cancellation. `Close()` requests
the same stop and joins; `Run` returns nil on that path. Use a bounded
poll inside each invocation. `Done()` broadcasts completion.

## Composition

Put [Retry](retry-decorator.md) around the inner `c.Do`, never around the
entire loop. Use [Probe](probe.md) for costly input to the sampler; a
failed refresh is not a reason to invent a count.

Each long poll has its own retry budget; the gate is free during the delay.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func workers(c limitful.Controller, poll func(context.Context) error) (*limitful.ParallelWorkers, error) {
	return limitful.NewParallelWorkers(func(ctx context.Context) error {
		return limitful.RetryDo(ctx, func(a context.Context) error {
			return c.Do(a, poll)
		}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
	}, 4)
}
```

## Observability

`Snapshot().Workers` and `.DesiredWorkers` show transitions. `WorkerStart`,
`WorkerStop`, `WorkerComplete`, `WorkerIncrement`, `WorkerAmountChange`,
`Sample` and `Failed` events expose lifecycle, duration and errors.

## Testing

Hold the one invocation on a channel. `synctest.Wait` establishes quiescence
after cancellation, so a missing join is visible without a real timer.

```go
package examples

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
)

func TestPollDrains(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}, 1), make(chan struct{})
		w, err := limitful.NewParallelWorkers(func(context.Context) error {
			started <- struct{}{}
			<-release
			return nil
		}, 1)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		result := make(chan error, 1)
		go func() { result <- w.Run(ctx) }()
		<-started
		cancel()
		synctest.Wait()
		if len(result) != 0 {
			t.Error("returned while poll was live")
		}
		close(release)
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("stop: %v", err)
		}
		if len(started) != 0 {
			t.Error("worker repeated after stop")
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Omitted (D-216) | Recurring async body | [Caller-owned `Run` or native consumers](decisions.md#go-011-does-go-need-parallelworkers) |
