# RetryDecorator: Retry

## Quick start

`Retry[T]` returns the eventual value or error. With no options it makes
three attempts in total, **including** the first call, and waits a fixed
100 ms before each retry ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)).

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func price(ctx context.Context, read func(context.Context) (int, error)) (int, error) {
	return limitful.Retry(ctx, read)
}
```

`WithAttempts(n)` and `WithDelay(d)` change those numbers. The fixed delay has
no jitter, so clients that fail together retry together; for many clients of
one service use `WithBackoff` instead.

## How it behaves

`RetryDo` is the same for a function that returns only an error. The
[retry contract](../../utilities/retry-decorator.md) repeats ordinary failures
and never a cancellation. Retry only idempotent work; the remote side may have
committed before it failed, so a write needs a durable idempotency key.

### What is retried

| Why the attempt failed | Retried? |
| --- | --- |
| Your function reported it: any error of its own, a dependency's timeout, even a `context.Canceled` from inside while your context is live | Yes |
| Limitful refused it: `ErrQueueFull`, `ErrWaitingRoomFull`, `ErrDeadlineUnreachable`, `ErrAlreadyQueued`, a group or weight refusal | Only if `WithShouldRetry` says so: a full queue signals overload, and retrying adds to it |
| Limitful timed it out: `ErrTimedOut` at any stage | Only if `WithShouldRetry` says so: after an execution timeout the work may already have had effects |
| An inner retry gave up: `ErrRetryExhausted` | Only if `WithShouldRetry` says so |
| Your context is done, or the error is `ErrCancelled`, `ErrClosed`, `ErrInvalidConfig`, `ErrInvalidJobOptions` or a panic | Never; the predicate is not asked |

The rule is [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure).
It looks inside a `*TaskError`: when your function calls a second gate and that
gate's queue is full, the failure is a refusal, not an error of your function.
There is no list of programmer errors; a bug that returns an error is retried.

`WithShouldRetry` **replaces** the first four rows, so a predicate that returns
true for everything also retries a full queue.

## Recipes

### Retry only a known dependency error

The caller's deadline covers the whole operation. Admission errors are not
task errors, so this predicate does not match them.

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
	}, limitful.WithDelay(200*time.Millisecond),
		limitful.WithShouldRetry(func(err error) bool {
			e, ok := err.(*limitful.TaskError)
			return ok && errors.Is(e, unavailable)
		}))
}
```

### Bound each attempt

Give the controller `WithExecutionTimeout`, and accept `ErrTimedOut` in the
predicate. Do not use `context.WithTimeout` around the controller's call: the
controller reports the end of that context as `ErrCancelled`, which is never
retried. An attempt that timed out may still have had its effect, so the work
must be idempotent.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func stockGate() (*limitful.RateController, error) {
	return limitful.NewRateController(8, limitful.WithMaxQueued(100), limitful.WithExecutionTimeout(2*time.Second))
}

func stock(ctx context.Context, gate limitful.Controller, read func(context.Context) (int, error), unavailable error) (int, error) {
	return limitful.Retry(ctx, func(a context.Context) (int, error) {
		return limitful.Call(a, gate, read)
	}, limitful.WithShouldRetry(func(err error) bool {
		return errors.Is(err, limitful.ErrTimedOut) || errors.Is(err, unavailable)
	}))
}
```

### Share one policy across a service

A policy is a slice of options. Spread it at every call site; the last value
of an option wins, so append to override one.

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

func balance(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), policy []limitful.RetryOption) (int, error) {
	return limitful.Retry(ctx, func(a context.Context) (int, error) {
		return limitful.Call(a, c, read)
	}, policy...)
}

func balanceOnce(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), policy []limitful.RetryOption) (int, error) {
	return balance(ctx, c, read, append(policy[:len(policy):len(policy)], limitful.WithAttempts(1)))
}
```

### Back off without holding a slot

`Attempt.Number` is one-based. The hook runs after every failed attempt; the
backoff function is pure and runs only when another attempt is allowed.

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
		log.Info("index attempt failed", "number", a.Number, "error", a.Err)
	}))
}
```

### Defer delivery to an owned queue

For notification delivery, `Submit(ctx, fn) error` reports acceptance, not
eventual success. The context bounds acceptance only. Once accepted, the
queue owns the attempt lifetime; pass immutable payloads, not a live request
or response writer. Delayed work is in memory, not durable dead-letter storage.

The terminal callback gets the outcome of every accepted job. By then the job
has given up its place, so the callback may submit a follow-up even when the
queue was full. It must not call `Close`, which waits for it.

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
			log.Error("notification failed", "id", e.JobID, "attempts", e.Attempts, "error", e.Err)
			return
		}
		log.Info("notification delivered", "id", e.JobID)
	}, limitful.WithDelay(time.Second), limitful.WithMaxQueued(100))
}
```

Return the acceptance result to the HTTP layer. The closure retains only
the message identifier and the service's sender function. `SubmitWith` gives the
job an ID of yours, which the callback receives as `JobID`. It accepts only
`ID`: any other job option returns `ErrInvalidJobOptions`, because it belongs to
the controller that the job calls.

```go
package examples

import (
	"context"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

func notify(q *limitful.DeferredRetryQueue, r *http.Request, send func(context.Context, string) error) error {
	id := r.PathValue("order")
	job := limitful.JobOptions{ID: "notify-" + id}
	return q.SubmitWith(r.Context(), job, func(ctx context.Context) error { return send(ctx, id) })
}
```

### Limit what a deferred queue runs at once

Every accepted job starts at once on its own goroutine: `WithMaxQueued` bounds
the unfinished jobs, not the running ones. Call a controller inside the job to
limit those. A refusal by a full controller is not retried, so give it a waiting
room for every job the queue may hold. Close the queue before the controller.

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

type mailer struct {
	gate    *limitful.RateController
	retries *limitful.DeferredRetryQueue
}

func newMailer(terminal func(limitful.Event)) (*mailer, error) {
	const unfinished = 1000
	gate, gateErr := limitful.NewRateController(8, limitful.WithMaxQueued(100),
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(unfinished))
	retries, queueErr := limitful.NewDeferredRetryQueue(terminal, limitful.WithMaxQueued(unfinished))
	if err := errors.Join(gateErr, queueErr); err != nil {
		return nil, err
	}
	return &mailer{gate, retries}, nil
}

func (m *mailer) send(ctx context.Context, deliver func(context.Context) error) error {
	return m.retries.Submit(ctx, func(ctx context.Context) error { return m.gate.Do(ctx, deliver) })
}

func (m *mailer) close() {
	m.retries.Close(limitful.Drain)
	m.gate.Close(limitful.Drain)
}
```

## Options and defaults

<!-- dx: fragment -->
```go
func Retry[T any](ctx context.Context, fn func(context.Context) (T, error), options ...RetryOption) (T, error)

func RetryDo(ctx context.Context, fn func(context.Context) error, options ...RetryOption) error

func NewDeferredRetryQueue(terminal func(Event), options ...DeferredRetryOption) (*DeferredRetryQueue, error)

func (q *DeferredRetryQueue) Submit(ctx context.Context, fn func(context.Context) error) error

func (q *DeferredRetryQueue) SubmitWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error
```

`terminal` is required: it receives one `RetryFinished` event per accepted job,
with `JobID`, `Attempts` and `Err`.

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithAttempts` | `int` | 3 | Total budget, including the first call; zero or negative returns `ErrInvalidConfig` before the first call |
| `WithDelay` | `time.Duration` | 100 ms | The same wait before every retry |
| `WithBackoff` | `Backoff`, a `func(Attempt) time.Duration` | none | Computes the wait. Together with `WithDelay` it is refused with `ErrInvalidConfig` |
| `ExponentialBackoff(base, maximum)` | `time.Duration` arguments | — | A `Backoff` doubling from base up to maximum; zero or less for maximum means no limit. It adds no jitter ([open](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)) |
| `WithShouldRetry` | `func(error) bool` | [the table above](#what-is-retried) | Never asked about a cancellation |
| `WithOnAttempt` | `func(Attempt)` | none | `Number int`, `Err error` after each failed attempt |
| `WithRetryPriority` | `RetryPriority` | `RetryPriorityNone`: a retry queues like new work | Or `RetryPriorityFull`, `RetryPriorityProbabilistic(p)`: retries go ahead of the jobs queued in the controller you call, except that every eighth start goes to the oldest job |
| `WithRandom`, `WithClock` | `func() float64`, `Clock` | system | Draw in [0,1) for probabilistic priority only; timer source |
| Deferred `WithMaxQueued` | `int` | 1024 | Unfinished jobs, running ones included; one more `Submit` returns `ErrQueueFull` |

## Errors and outcomes

Once your context has ended, a failure is always the first row, whoever noticed
the end first. The rows about your function's error apply only while it is live.

| Result | When |
| --- | --- |
| `*Error` with `ErrCancelled` | Your context is done. The cause matches the context's and every attempt's error; the stage is `Queued` if the function never ran, `Executing` otherwise |
| The attempt's own error, unchanged | The [table above](#what-is-retried) says never, or the **first** attempt failed in a way that is not retried |
| `*RetryExhaustedError` | The last allowed attempt failed, or a **later** one failed in a way that is not retried |
| `*TaskError` with a `*PanicError` | The function panicked |
| `*Error` with `ErrContractViolation` | A function given as an option panicked |
| `*Error` with `ErrInvalidConfig` | An option is invalid; nothing ran |

`RetryExhaustedError` has `Attempts int`, `Last() error` and `Unwrap() []error`
with **every** attempt's error in order. So `errors.Is(err, someCause)` matches
any attempt, not necessarily the last. An error returned unchanged does not
carry the earlier attempts' errors; `WithOnAttempt` sees them all.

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

Cancelling the context ends a wait at once. `Retry` runs your function on the
goroutine that called it, so during an attempt it returns when the function
does. A controller inside [returns at once](controller.md#who-stops-what) while
its work may still be running, so a cancelled payment may still go through. The
context's deadline covers all attempts and waits together.

The deferred queue's attempts do not inherit the submitting handler's
cancellation, only its context values. `Close(Drain)` runs the remaining
attempts after their usual delays. `Close(CancelPending)` ends waiting jobs,
including those whose first attempt has not begun, and cancels the contexts of
running ones. Both wait for the terminal callbacks.

## Composition

### Both orders

**Retry outside the controller** is the order to use. Each attempt goes
through admission again, takes its own slot, spends its own credits, and
gives the slot back before the wait. Group routing is re-evaluated too.

**Retry inside the controller** is accepted as well, without a warning
([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)).
One slot is held across all attempts **and** the waits between them, so eight
failing calls can block a gate of eight while they sleep. Use it when the
sequence must not be interleaved, for example while it holds a device or a
session. A start-rate limit sees one start: it does not count the later
attempts, so the vendor can receive more calls than the limit says.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

// outside: every attempt is admitted and counted; no slot is held while waiting.
func outside(ctx context.Context, c limitful.Controller, read func(context.Context) error) error {
	return limitful.RetryDo(ctx, func(a context.Context) error { return c.Do(a, read) })
}

// inside: one admission and one slot for all attempts and waits.
func inside(ctx context.Context, c limitful.Controller, calibrate func(context.Context) error) error {
	return c.Do(ctx, func(work context.Context) error { return limitful.RetryDo(work, calibrate) })
}
```

An accumulator retry should repeat the idempotent batch, not individual rows
that are already committed ([recipe](async-accumulator.md#composition)).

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
