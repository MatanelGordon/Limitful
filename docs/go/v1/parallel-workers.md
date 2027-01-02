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
A sample of 0 is clamped to the minimum. A negative, failed or timed-out sample
is reported and keeps the current count. Scaling down finishes the current call;
scaling back up creates fresh workers.

- **How many workers.** Without `WithSample` there are always `maxWorkers`. With
  it the pool starts at `WithMinWorkers` and each sample moves it toward the
  sampled number.
- **Never wait forever.** `Close` and every scale-down wait for the running
  call and do not cancel its context. A call that waits only for input and
  `ctx.Done()` makes both hang while the source is idle. Return nil after a
  short poll. Closing the input also ends the wait, but only when it ends.
- **Pace it yourself.** A worker calls the function again as soon as it returns,
  also after an error or a panic, and there is no backoff. Spend the short poll
  waiting, also when the source is failing, instead of returning at once.

## Recipes

### Run four independent pollers

Without a sampler the count is fixed. The supplied long poll must return
eventually, even when the broker is idle.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func consume(ctx context.Context, poll func(context.Context) error) error {
	w, err := limitful.NewParallelWorkers(poll, 4)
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
received job is abandoned. When the producer closes the channel, `Close` lets
the jobs already taken finish, and `Run` returns nil.

```go
package examples

import (
	"context"
	"sync"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func resizeEmails(ctx context.Context, jobs <-chan string, send func(context.Context, string) error) error {
	var w *limitful.ParallelWorkers
	// On its own goroutine, because Close waits for the function that calls it.
	inputClosed := sync.OnceFunc(func() { go w.Close() })
	w, err := limitful.NewParallelWorkers(func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
			return nil // idle: lets a scale-down retire this worker
		case to, ok := <-jobs:
			if !ok {
				inputClosed()
				return nil
			}
			return send(ctx, to)
		}
	}, 16, limitful.WithMinWorkers(2),
		limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) {
			return 2 + len(jobs)/50, nil // clamped to [2, 16]
		}))
	if err != nil {
		return err
	}
	return w.Run(ctx)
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
| `WithMinWorkers` | `int` | 1 | Lower bound, and the count a sampled pool starts with |
| Constructor options | `...WorkerOption` | none | Optional worker settings |
| `WithSample` | `func(context.Context, WorkerSnapshot) (int, error)` | absent | Desired count; without it the count is fixed and the other sampling options are refused |
| `WithSampleInterval` | `time.Duration` | 1 second | Sampling period |
| `WithSamplerTimeout` | `time.Duration` | sample interval | A late sample is discarded and reported as `Failed` |
| `WithStartupSampling` | `StartupSampling` | `SamplingImmediate` | `SamplingDeferred` waits a period |
| `WithMaxScalingDelta` | `int` | 1 | Changes per sample |
| `WithClock` | `Clock` | system | Timer source |
| `WithSynchronization`, `WithAdaptive`, `WithClassify`, `WithSafety` | | | Refused with `ErrInvalidConfig`: only `WithSample` sets the number of workers, and workers belong to one process. To share a limit, call a synchronized controller inside `work` |
| `WithObserver` | `func(Event)` | none | Synchronous, lossless [raw events](observability.md) for this owner |

## Errors and outcomes

Failures of the work function and the sampler never end `Run`; they arrive only
as `Failed` events, so observe those. Filter on the kind: `WorkerComplete`
carries the same error. `Run` returns `ctx.Err()` when its context ended, nil
after `Close()`, and `ErrClosed` when the pool has already run once.

```go
package examples

import (
	"context"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func watch(ctx context.Context, log *slog.Logger, poll func(context.Context) error) error {
	w, err := limitful.NewParallelWorkers(poll, 3, limitful.WithObserver(func(e limitful.Event) {
		if e.Kind == limitful.Failed {
			log.Error("poll or sample failed", "worker", e.WorkerID, "error", e.Err)
		}
	}))
	if err != nil {
		return err
	}
	return w.Run(ctx)
}
```

## Cancellation and deadlines

Cancelling the context of `Run` cancels the context of every running
invocation at once ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped));
`Run` returns `ctx.Err()` after the last one has returned. `Close()` is the
gentle stop: no new invocation starts, running ones finish with a live context,
and `Run` returns nil. Cancel the context afterwards if that takes too long;
`Run` then returns `ctx.Err()` after all. Scaling down never cancels an
invocation. Never call `Close` from the work function, the sampler or an
observer: it would wait for itself. `Done()` broadcasts completion.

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
