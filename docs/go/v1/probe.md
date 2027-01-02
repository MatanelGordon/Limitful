# Probe

## Quick start

Monitor remaining vendor credits. Construction starts the first refresh;
the creator must call `Close()` even if no reader ever asks for a value.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func credits(read func(context.Context) (int, error)) (*limitful.Probe[int], error) {
	return limitful.NewProbe(read, 5*time.Second)
}
```

## How it behaves

[Probe](../../utilities/probe.md) waits one interval after a measurement ends,
never overlaps two and skips the intervals that a slow one missed. `Current() (T, bool)`
returns the last success, even after failure. A [channel of samples](decisions.md#go-014-should-probe-stream-readings)
instead makes readers compete. Publish immutable values; clone mutable data
inside `read` before returning it.

## Recipes

### Distinguish stale from missing

Use one atomic view. Zero remaining credits is meaningful; do not confuse it
with absence or decide freshness by calling `Current` and `Snapshot` separately.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func ready(p *limitful.Probe[int]) bool {
	s := p.Snapshot()
	return s.HasValue && s.IsFresh && s.Value > 0
}
```

### Give a slow check its own deadline

Refresh every ten seconds after completion. Allow the last successful
measurement to remain useful for thirty seconds.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func health(ping func(context.Context) (bool, error)) (*limitful.Probe[bool], error) {
	return limitful.NewProbe(ping, 10*time.Second,
		limitful.WithRefreshTimeout(2*time.Second), limitful.WithFreshFor(30*time.Second))
}
```

### Share one due-time scheduler

`ProbeFactory.Scheduler()` supplies a `ProbeScheduler` to probes of any
result type: one timer, and optionally a cap on concurrent refreshes. When the
cap binds, the probe due longest goes first and refreshes once, not once per
missed interval. Closing the factory [closes its probes](#cancellation-and-deadlines).

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func monitor(read func(context.Context) (int, error), ping func(context.Context) (bool, error), serve func(*limitful.Probe[int], *limitful.Probe[bool]) error) error {
	f, err := limitful.NewProbeFactory(limitful.WithMaxConcurrentRefreshes(1))
	if err != nil {
		return err
	}
	defer f.Close()
	shared := limitful.WithScheduler(f.Scheduler())
	quota, err := limitful.NewProbe(read, time.Minute, shared)
	if err != nil {
		return err
	}
	status, err := limitful.NewProbe(ping, time.Second, shared)
	if err != nil {
		return err
	}
	return serve(quota, status)
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `read`, `every` | `func(context.Context) (T, error)`, `time.Duration` | required | Positive fixed delay |
| Probe and factory options | `...ProbeOption`, `...ProbeFactoryOption` | none | Keep shared policy settings in typed slices |
| `WithFreshFor` | `time.Duration` | 3 × `every` | Age at which a reading stops being fresh. Three intervals let a reading outlast one refresh that fails quickly; one that fails only at its timeout uses them up |
| `WithRefreshTimeout` | `time.Duration` | `every` | Cancels the context of the current read |
| `WithHistoryCapacity` | `int` | 1 | Successful readings that `History()` keeps |
| `WithClock`, `WithScheduler` | `Clock`, `ProbeScheduler` | system, private | Timer source and shared scheduler. Both together are refused with `ErrInvalidConfig`: give the clock to `NewProbeFactory` |
| `WithObserver` | `func(Event)` | none | Synchronous, lossless [raw events](observability.md) for this owner |
| Factory `WithMaxConcurrentRefreshes` | `int` | unlimited | Positive cap across registered probes, not a bound on registrations |

## Errors and outcomes

`LastFailure` is diagnostic, not a replacement value. Check it even if a
previous success is still fresh. The application chooses fallback behavior.

| `LastFailure` | When |
| --- | --- |
| `nil` | The last finished refresh succeeded, or none has finished |
| `*TaskError` | `read` returned an error or panicked (`*PanicError` inside) |
| `*Error`, `ErrTimedOut` at `Execution` | `read` returned an error after the refresh timeout; that error is the `Cause` |

A value that arrives after the timeout still counts as a success.
`NewProbe` returns `ErrInvalidConfig` for an invalid setting and `ErrClosed`
when the factory behind its scheduler is closed.

```go
package examples

import (
	"errors"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func budget(p *limitful.Probe[int], log *slog.Logger) (int, error) {
	s := p.Snapshot()
	if s.LastFailure != nil {
		log.Warn("refresh failed", "error", s.LastFailure)
	}
	if !s.HasValue || !s.IsFresh {
		return 0, errors.New("no fresh quota")
	}
	return s.Value, nil
}
```

## Cancellation and deadlines

`read` must honor its context. It ends at the refresh timeout and when the
probe closes; `context.Cause` tells which, `ErrTimedOut` or `ErrClosed`. The
probe waits for a read that ignores it, without a limit: the next refresh is late
rather than overlapping, and the read keeps its place under
`WithMaxConcurrentRefreshes`. A reader cancelling its own request has no effect on the probe.

`Close()` stops refreshing, cancels a running read, waits for it and drops its
result. The last reading stays available. `ProbeFactory.Close()` does this for
all its probes together, and a later `NewProbe` on its scheduler fails. Never call
either from `read` or an observer: it would wait for itself.

## Composition

Use cached `Snapshot()` in an [adaptive policy](adaptive-capacity-policy.md).
For idempotent measurements, place [Retry](retry-decorator.md) inside `read`
and outside any shared gate. Bound the whole refresh independently. The
inner controller should have its own execution timeout for a stuck read.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func monitorQuota(c limitful.Controller, read func(context.Context) (int, error)) (*limitful.Probe[int], error) {
	return limitful.NewProbe(func(ctx context.Context) (int, error) {
		return limitful.Retry(ctx, func(a context.Context) (int, error) {
			return limitful.Call(a, c, read)
		}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
	}, time.Minute)
}
```

## Observability

`ProbeSnapshot[T]` carries `Value T`, `HasValue`, `IsFresh` (bool),
`LastSuccessfulAt`, `LastAttemptAt` (time.Time), `LastFailure error` and
`Generation uint64` incremented on success. Observe `Refreshed` and `Failed`. A failed refresh
emits `Failed` with `Reason` `refresh`. One that runs out of time does so at the
timeout, before `read` has returned, so a read that hangs is visible; a value
that it still returns later counts.

`History() []ProbeSample[T]` copies the last successful readings, oldest first,
each with `Value`, `SampledAt` and `Generation`.

To react to refreshes, use `Changed() <-chan struct{}`. It returns a channel
that is closed at the next published refresh, successful or not. All readers
wake, none delays a refresh, and refreshes published while you are busy merge
into one signal. Each channel signals once, so ask for a new one each time,
in this order: **`Changed()`, then `Snapshot()`, then wait.** Reading first
can miss a refresh that is published in between. Nothing is published
after `Close`, so wait on `Done()` too.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func followQuota(ctx context.Context, quota *limitful.Probe[int], apply func(int)) {
	var seen uint64
	for {
		changed := quota.Changed() // before Snapshot, or a refresh can be missed
		if s := quota.Snapshot(); s.Generation != seen {
			seen = s.Generation
			apply(s.Value)
		}
		select {
		case <-changed:
		case <-quota.Done():
			return
		case <-ctx.Done():
			return
		}
	}
}
```

## Testing

Advance past exactly one later refresh. `synctest.Wait` lets each
publication finish before reading the generation.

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

func TestLastSuccess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := 0
		p, err := limitful.NewProbe(func(context.Context) (int, error) {
			n++
			if n == 1 {
				return 9, nil
			}
			return 0, errors.New("offline")
		}, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		synctest.Wait()
		<-time.After(1500 * time.Millisecond)
		synctest.Wait()
		s := p.Snapshot()
		if s.Value != 9 || s.Generation != 1 || s.LastFailure == nil {
			t.Fatalf("lost last success: %+v", s)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Tagged current value | No dedicated surface yet | [Value and presence bool, factory scheduler](decisions.md#go-014-should-probe-stream-readings) |
