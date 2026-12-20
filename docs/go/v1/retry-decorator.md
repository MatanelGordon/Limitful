# RetryDecorator: Retry

## Quick start

`Retry[T]` returns the eventual value or error. Try an idempotent lookup
at most three times, **including** the first call, one second apart. The
attempt budget and the delay are required while their portable defaults are
[Undecided](../../utilities/retry-decorator.md#open-items)
([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func price(ctx context.Context, read func(context.Context) (int, error)) (int, error) {
	return limitful.Retry(ctx, read, limitful.WithAttempts(3), limitful.WithDelay(time.Second))
}
```

## How it behaves

The [retry contract](../../utilities/retry-decorator.md) repeats ordinary
failures by default, never cancellation. A predicate can narrow this set.
Use a specific predicate for production writes and a durable idempotency key
where the remote side might already have committed.

## Recipes

### Retry only a known dependency error

Keep the caller's deadline on the whole operation. The inner controlled
function receives its own execution context. Admission errors are not task
errors and so do not match this predicate.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func quote(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), unavailable error) (int, error) {
	return limitful.Retry(ctx, func(a context.Context) (int, error) {
		return limitful.Call(a, c, read)
	}, limitful.WithAttempts(3), limitful.WithDelay(100*time.Millisecond),
		limitful.WithShouldRetry(func(err error) bool {
			e, ok := err.(*limitful.TaskError)
			return ok && errors.Is(e, unavailable)
		}))
}
```

### Share one policy across a service

A policy is an ordinary `[]limitful.RetryOption`. Build it once and spread it
at every call site; a later option of the same kind wins, so one call can
append an override without copying the rest.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func ledgerRetry(unavailable error) []limitful.RetryOption {
	return []limitful.RetryOption{
		limitful.WithAttempts(4),
		limitful.WithBackoff(limitful.ExponentialBackoff(100*time.Millisecond, 2*time.Second)),
		limitful.WithShouldRetry(func(err error) bool { return errors.Is(err, unavailable) }),
	}
}

func balance(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), unavailable error) (int, error) {
	return limitful.Retry(ctx, func(a context.Context) (int, error) {
		return limitful.Call(a, c, read)
	}, ledgerRetry(unavailable)...)
}

func balanceOnce(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), unavailable error) (int, error) {
	return limitful.Retry(ctx, func(a context.Context) (int, error) {
		return limitful.Call(a, c, read)
	}, append(ledgerRetry(unavailable), limitful.WithAttempts(1))...)
}
```

### Back off without holding a slot

`Attempt.Number` is one-based. The hook observes each attempt; the backoff
function is pure and runs only when another attempt is allowed.

```go
package examples

import (
	"context"
	"log/slog"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func syncIndex(ctx context.Context, c limitful.Controller, save func(context.Context) error, log *slog.Logger) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.Do(a, save)
	}, limitful.WithAttempts(4), limitful.WithBackoff(func(a limitful.Attempt) time.Duration {
		return time.Duration(a.Number) * 100 * time.Millisecond
	}), limitful.WithOnAttempt(func(a limitful.Attempt) {
		log.Info("index attempt", "number", a.Number)
	}))
}
```

### Defer delivery to an owned queue

For notification delivery, `Submit(ctx, fn) error` reports acceptance, not
eventual success. The context bounds acceptance only. Once accepted, the
queue owns the attempt lifetime; pass immutable payloads, not a live request
or response writer. Close it with `Drain` before closing its
borrowed controller. Delayed work is in memory, not durable dead-letter storage.

```go
package examples

import (
	"log/slog"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func notifications(log *slog.Logger) (*limitful.DeferredRetryQueue, error) {
	return limitful.NewDeferredRetryQueue(func(e limitful.Event) {
		if e.Err != nil {
			log.Error("notification failed", "id", e.JobID, "error", e.Err)
			return
		}
		log.Info("notification delivered", "id", e.JobID)
	}, limitful.WithMaxQueued(100), limitful.WithAttempts(3), limitful.WithDelay(time.Second))
}
```

Return the acceptance result to the HTTP layer. The closure retains only
the message identifier and the service's sender function.

```go
package examples

import (
	"context"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

func notify(q *limitful.DeferredRetryQueue, r *http.Request, send func(context.Context, string) error) error {
	id := r.PathValue("order")
	return q.Submit(r.Context(), func(ctx context.Context) error { return send(ctx, id) })
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `Retry`, `RetryDo`, `NewDeferredRetryQueue` options | `...RetryOption`, `...RetryOption`, `...DeferredRetryOption` | none | Value, error-only and deferred entry points |
| `WithAttempts` | `int` | **required** while [Undecided](../../utilities/retry-decorator.md#open-items) | Total positive budget, including the first call; omitting it returns `ErrInvalidConfig` before the first call |
| `WithShouldRetry` | `func(error) bool` | every ordinary failure | Never called for cancellation |
| `WithDelay` or `WithBackoff` | `time.Duration` or `func(Attempt) time.Duration` | one is **required** while [Undecided](../../utilities/retry-decorator.md#defaults) | Fixed or computed delay, not both |
| `ExponentialBackoff(base, maximum)` | `time.Duration` arguments | opt-in | Returns a `func(Attempt) time.Duration` doubling from base to the cap, no implicit jitter |
| `WithOnAttempt` | `func(Attempt)` | none | `Number int`, `Err error` after attempt |
| `WithRetryPriority` | `RetryPriority` | [Undecided](../../utilities/retry-decorator.md#open-items); unset submits each attempt exactly as your function does | `RetryPriorityFull`, `RetryPriorityNone` or `RetryPriorityProbabilistic(p)`; full may starve new work |
| `WithRandom`, `WithClock` | `func() float64`, `Clock` | system | Draw in [0,1) for probabilistic priority only; timer source |
| Terminal callback | `func(Event)` | required for deferred | `RetryFinished` is the final receipt |
| Deferred `WithMaxQueued` | `int` | **required** while [Undecided](../../utilities/retry-decorator.md#open-items) | Finite delayed backlog; full-queue arbitration is open |

## Errors and outcomes

Exhaustion returns `*RetryExhaustedError`: `Attempts int`, `Unwrap() []error`
holding **every** attempt's error in attempt order, and `Last() error`.
`errors.Is(err, limitful.ErrRetryExhausted)` answers "did we run out?";
`errors.Is(err, someCause)` matches **any** attempt, not necessarily the last.
Predicate-declined aggregation is
[Undecided](../../utilities/retry-decorator.md#open-items); handle a direct
failure as well. Invalid options fail before the first invocation.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func diagnosis(err error) error {
	if e, ok := errors.AsType[*limitful.RetryExhaustedError](err); ok {
		return fmt.Errorf("%d attempts, last %v: %w", e.Attempts, e.Last(), err)
	}
	if errors.Is(err, limitful.ErrCancelled) {
		return fmt.Errorf("stopped without another attempt: %w", err)
	}
	return err
}
```

## Cancellation and deadlines

Caller cancellation, context expiration and semantic cancellation are
terminal, including during backoff. A controller's own execution timeout is
a distinct failure; match the outer category before inspecting its cause.
For `RetryDo(ctx, fn, options...) error`, `fn` is `func(context.Context) error`.

| Outcome | Retried by default? |
| --- | --- |
| Success | No |
| Retry context done, `ErrCancelled`, wrapped `context.Canceled` | No, terminal even if a predicate says yes |
| `ErrClosed` | No: the owner is shutting down, so every further attempt would be refused too |
| Deadline of the retry context | No, terminal |
| Ordinary task failure | Yes, within budget |
| Dependency's own `context.DeadlineExceeded` while caller is live, `ErrTimedOut`, queue pressure, invalid options or deadline refusal from the inner gate | [Undecided](../../utilities/retry-decorator.md#open-items): ordinary failure set is open. Supply `WithShouldRetry` explicitly; never retry bad input. |

An invalid retry configuration is not an attempt. The deferred queue's
`CancelPending` cancels delayed attempts; an accepted request does not
inherit later cancellation of the HTTP handler.
Do not treat an abandoned call as proof that no payment took place.

## Composition

`Retry → Call → work` releases capacity before sleeping. Putting `Retry`
inside `Do` holds the slot and is not the supported order. Re-enter normal
admission on each attempt, including [group routing](dynamic-group-controller.md).
An accumulator retry should repeat the idempotent batch, not individual
already-committed rows. For example, retry an idempotent tenant read only
on the explicitly identified domain failure.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func refresh(ctx context.Context, c *limitful.DynamicGroupController[string, string], read func(context.Context) error, busy error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error {
		return c.For("north").Do(a, read)
	}, limitful.WithAttempts(3), limitful.WithDelay(time.Second),
		limitful.WithShouldRetry(func(err error) bool { return errors.Is(err, busy) }))
}
```

## Observability

Use the attempt hook (`WithOnAttempt`) for awaited calls, and the gate's own `WithObserver` for the admission events of each attempt; `WithObserver` is not a `RetryOption`. The function
retains no global counters. `DeferredRetryQueue.Snapshot()` includes
`Attempts` and `Delayed`; the terminal callback receives `RetryFinished`.

## Testing

Two failed calls have one intervening delay. Inspect both causes under
virtual time rather than relying on a wall-clock threshold.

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

func TestExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		first, last := errors.New("offline"), errors.New("busy")
		n := 0
		start := time.Now()
		_, err := limitful.Retry(t.Context(), func(context.Context) (int, error) {
			n++
			if n == 1 {
				return 0, first
			}
			return 0, last
		}, limitful.WithAttempts(2), limitful.WithDelay(time.Minute))
		if n != 2 || !errors.Is(err, limitful.ErrRetryExhausted) || !errors.Is(err, first) ||
			!errors.Is(err, last) || time.Since(start) != time.Minute {
			t.Fatalf("calls=%d err=%v", n, err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| `withRetry` | No dedicated surface yet | [Generic outer function](decisions.md#go-006-where-does-retry-sit) |
| Exhausted union | Result convention | [Multi-error tree](decisions.md#go-005-what-crosses-the-error-boundary) |
