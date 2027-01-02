# Limitful for Go

Limitful bounds how much work your service starts and how much of it runs at
once: a hard in-flight ceiling or a per-period start rate, a **bounded**
queue in front of it, per-stage timeouts, typed errors and events. A burst
of requests becomes a controlled line instead of an outage. You hand a
controller the function you already have; it decides when that function may
run, runs it, and gives you back an ordinary `(T, error)`.
Share one controller across goroutines; each call gets exactly one outcome,
even when the queue is full.

> **Status: v1 is being implemented on this branch.** These pages define the
> surface it implements; nothing is released yet. Behavior is owned by the
> language-neutral [specification](../../README.md); Go choices are recorded in
> [decisions.md](decisions.md) (`GO-nnn`), verified in
> [research.md](research.md) and reviewed in [dx-review.md](dx-review.md).

## Install

Go 1.26 or newer ([GO-009](decisions.md#go-009-which-runtime-and-language-floor)).
The core module depends only on the standard library. Per
[ADR-0003](../../../.adr/0003-native-language-package-roots.md) the module
path ends in `go`; the package name is `limitful`.

```sh
go get github.com/MatanelGordon/Limitful/go
```

| Module | Add it when you want | Page |
| --- | --- | --- |
| `github.com/MatanelGordon/Limitful/go` | Every controller, `Retry`, accumulators, `Probe`, and `limitfultest.ManualClock` for tests | this guide |
| `github.com/MatanelGordon/Limitful/go/redis` | One limit shared by several processes through go-redis v9 | [Redis](redis-synchronization.md) |
| `github.com/MatanelGordon/Limitful/go/grpc` | Unary and stream interceptors | [Integrations](integrations.md) |
| `github.com/MatanelGordon/Limitful/go/opentelemetry` | Metrics and spans from your providers | [Observability](observability.md#opentelemetry-inject-providers) |
| `github.com/MatanelGordon/Limitful/go/prometheus` | A pull collector for queue depth and in-flight work | [Observability](observability.md#prometheus-pull-current-depth) |

HTTP middleware and transports, `log/slog`, `errgroup`, `conc` and `iter`
need no adapter module ([GO-016](decisions.md#go-016-which-integrations-live-in-core)).

## 60-second quick start

At most eight checkouts write to the database at once, up to 100 more wait in
a bounded queue, and the 109th concurrent request gets HTTP 503 instead of
growing memory.

```go
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	db, err := sql.Open("postgres", "postgres://localhost/shop") // with your driver imported
	if err != nil {
		return err
	}
	defer db.Close()

	writes, err := limitful.NewRateController(8, limitful.WithMaxQueued(100))
	if err != nil {
		return err
	}
	defer writes.Close(limitful.Drain) // runs before db.Close: joins accepted writes first

	http.HandleFunc("POST /orders/{id}/checkout", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		err := writes.Do(r.Context(), func(ctx context.Context) error {
			_, err := db.ExecContext(ctx, "UPDATE orders SET state = 'paid' WHERE id = $1", id)
			return err
		})
		switch {
		case errors.Is(err, limitful.ErrQueueFull):
			http.Error(w, "busy, retry shortly", http.StatusServiceUnavailable)
		case err != nil:
			http.Error(w, "checkout failed", http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	})
	return http.ListenAndServe(":8080", nil)
}
```

- `NewRateController(8, …)` is a concurrency limit: eight **at once**, not
  eight per second. For a start rate use
  [`ThroughputController`](throughput-controller.md).
- `WithMaxQueued(100)` is optional. Every queue is finite: without it the
  bound is 1024 ([GO-004](decisions.md#go-004-how-are-settings-validated)).
  Size it as concurrency × tolerable wait ÷ latency ([sizing](controller.md#sizing-the-bounds)):
  8 slots, 1 s of patience and 80 ms writes give 100.
- `Do` waits for a slot, then runs your function and returns its error. The
  ninth request waits; when the queue is full, `Do` returns `ErrQueueFull` at
  once (overflow rejects by default).
- Pass the function's own `ctx` to the database: it is cancelled when the client
  disconnects. `Do` does not wait for the function then, so after an error do
  not read variables the function writes ([runtime model](#runtime-model)).
- `Call[T]` is the same for functions that return a value, and hands it over
  safely; `Wrap` binds a function once and returns one with the same signature.

## Which utility do I need?

| You need | Use | Go-native direction |
| --- | --- | --- |
| At most N operations in flight (DB connections, a vendor's concurrency limit) | [RateController](rate-controller.md) | One shared gate; `Do`, `Call`, `Wrap` |
| At most N starts per period (100 requests per second) | [ThroughputController](throughput-controller.md) | Pick a strategy explicitly; credits spent at launch |
| A limit per known class (plan tier, endpoint family) | [GroupedRateController](grouped-rate-controller.md) | `NewGroup` with predicates; `For(input)` |
| A limit per runtime key (tenant, API key, IP) | [DynamicGroupController](dynamic-group-controller.md) | Typed key selector, idle TTL, finite key cap |
| Many callers' rows turned into one bulk call | [AsyncAccumulator](async-accumulator.md) | Blocking `Submit(ctx, row)` from concurrent goroutines |
| Bulk calls bounded by bytes or tokens | [WeightedAsyncAccumulator](weighted-async-accumulator.md) | Weight computed once at `Submit` |
| Retry with backoff, without holding a slot while waiting | [Retry](retry-decorator.md) | Generic `Retry` outside the gate; `DeferredRetryQueue` for fire-and-forget |
| Recurring background loops with a sampled worker count | [ParallelWorkers](parallel-workers.md) | Blocking `Run(ctx)`; plain goroutines for fixed counts |
| Capacity that adapts to throttling | [AdaptiveCapacityPolicy](adaptive-capacity-policy.md) | A small policy; your number stays the hard ceiling |
| A periodically refreshed value (health, quota, lag) | [Probe](probe.md) | Non-consuming `Current()` and `Snapshot()` |
| One limit shared by several processes | [SynchronizationProvider](synchronization-provider.md), [Redis](redis-synchronization.md) | Inject a scope; accurate or loose |
| One function over thousands of inputs | [Channels and iterators](channels.md#fan-out-over-many-inputs) | `limitful.Map` over an `iter.Seq`; `iter.Seq2` for lazy reads |
| HTTP, gRPC, `errgroup`, `conc` | [Integrations](integrations.md) | Decorate at the protocol boundary |
| Logs, metrics, traces | [Observability](observability.md) | `Subscribe`, `WithObserver`, `Snapshot` |
| Deterministic time in tests | [Testing](testing.md) | `synctest`, `limitfultest.ManualClock` |

At 100 starts per second, ten-second calls can pile up to about 1,000 in
flight: a rate of starts is not a concurrency bound. Combine both when you
need both ([composition](throughput-controller.md#composition)). A bare
ceiling with no queue, stage timeouts or events is just
`golang.org/x/sync/semaphore`.

## Two users, one surface

### Simple: limit the calls you already make

A payments service limits its gateway to 16 charges in flight. The service
type keeps its own method signature; Limitful is an implementation detail.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Gateway interface {
	Charge(ctx context.Context, orderID string, cents int) (string, error)
}

type Payments struct {
	gateway Gateway
	limit   *limitful.RateController
}

func NewPayments(gateway Gateway) (*Payments, error) {
	limit, err := limitful.NewRateController(16, limitful.WithMaxQueued(500))
	if err != nil {
		return nil, err
	}
	return &Payments{gateway: gateway, limit: limit}, nil
}

func (p *Payments) Charge(ctx context.Context, orderID string, cents int) (string, error) {
	return limitful.Call(ctx, p.limit, func(work context.Context) (string, error) {
		return p.gateway.Charge(work, orderID, cents)
	})
}

func (p *Payments) Close() { p.limit.Close(limitful.Drain) }
```

### Advanced: the same controller, every seam

The same constructor and the same `Call`, now with bounded waiting, stage
timeouts, a cluster-wide limit, an observer, a second operation sharing the
budget with deduplication, per-job metadata, retries outside the gate and an
outcome for every error category.

```go
package examples

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type Charge struct {
	OrderID        string
	IdempotencyKey string
	Cents          int
}

type Gateway interface {
	Charge(ctx context.Context, c Charge) (string, error)
	Refund(ctx context.Context, orderID string) error
	Transient(err error) bool
}

var ErrPaymentsBusy = errors.New("payments busy")

type Payments struct {
	gate   limitful.JobController // the "charge" view of owner
	owner  *limitful.RateController
	gw     Gateway
	refund func(context.Context, string) error
}

func NewPayments(gw Gateway, cluster limitful.SynchronizationScope, log *slog.Logger) (*Payments, error) {
	gate, err := limitful.NewRateController(32,
		limitful.WithMaxQueued(2000),
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(500),
		limitful.WithQueueWaitTimeout(2*time.Second),
		limitful.WithExecutionTimeout(10*time.Second),
		limitful.WithSynchronization(cluster), // 32 across every instance sharing the scope
		limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.ItemComplete && e.Err != nil {
				log.Warn("payment job incomplete", "job", e.JobID, "stage", e.Stage, "error", e.Err)
			}
		}))
	if err != nil {
		return nil, fmt.Errorf("payments gate: %w", err)
	}
	// A second operation on the same budget, named in events; a queued
	// duplicate refund is rejected with ErrAlreadyQueued.
	refund := limitful.WrapDo(limitful.Named(gate, "refund"), gw.Refund,
		limitful.WithDeduplicateBy(func(orderID string) string { return orderID }))
	return &Payments{gate: limitful.Named(gate, "charge"), owner: gate, gw: gw, refund: refund}, nil
}

func (p *Payments) Charge(ctx context.Context, c Charge) (string, error) {
	// One start budget for all attempts: a retry cannot start after it.
	job := limitful.JobOptions{
		ID:       c.IdempotencyKey,
		Priority: 2,
		Deadline: time.Now().Add(500 * time.Millisecond),
	}
	id, err := limitful.Retry(ctx, func(attempt context.Context) (string, error) {
		return limitful.CallWith(attempt, p.gate, job, func(work context.Context) (string, error) {
			return p.gw.Charge(work, c)
		})
	}, limitful.WithBackoff(limitful.ExponentialBackoff(200*time.Millisecond, 2*time.Second)),
		limitful.WithShouldRetry(func(err error) bool {
			task, ok := err.(*limitful.TaskError)
			return ok && p.gw.Transient(task.Err)
		}))
	switch e := err.(type) {
	case nil:
		return id, nil
	case *limitful.RetryExhaustedError:
		return "", fmt.Errorf("charge %s: %d attempts failed, last: %w", c.OrderID, e.Attempts, e.Last())
	case *limitful.TaskError:
		return "", fmt.Errorf("charge %s declined: %w", c.OrderID, e.Err)
	case *limitful.Error:
		full := errors.Is(e, limitful.ErrWaitingRoomFull)
		waitedTooLong := errors.Is(e, limitful.ErrTimedOut) && e.Stage != limitful.Execution
		if full || waitedTooLong {
			return "", fmt.Errorf("%w: %w", ErrPaymentsBusy, e)
		}
		return "", fmt.Errorf("charge %s not run at %s: %w", c.OrderID, e.Stage, e)
	}
	return "", err
}

func (p *Payments) Refund(ctx context.Context, orderID string) error {
	return p.refund(ctx, orderID)
}

// Close returns when no charge or refund is running any more.
func (p *Payments) Close() { p.owner.Close(limitful.Drain) }
```

The simple example is a strict subset. Adding options never changes how work
is submitted: `Call` became `CallWith` only to attach `JobOptions`, `Named`
labels each operation's events without creating a second budget, and `Retry`
sits **outside** the gate so a backoff never holds a slot
([both orders](retry-decorator.md#both-orders)). The start deadline is
computed once, so the three attempts (the default) share one 500 ms start
budget; once it passes, the next attempt fails fast with
`ErrDeadlineUnreachable` instead of queueing.

## Runtime model

- **The work runs on a goroutine of its own**
  ([GO-009](decisions.md#go-009-which-runtime-and-language-floor)). `Do` and
  `Call` block until the outcome is known; `Submit` blocks until its batch replies.
- **Concurrency is yours.** A loop of `Do` calls is serial. Overlap comes
  from goroutines you start: one per HTTP request, an `errgroup`, or
  [`limitful.Map`](channels.md#fan-out-over-many-inputs) for many inputs.
  Limitful bounds its queue and waiting room; bound your own goroutines
  before they reach it.
- **Cancellation flows down** ([GO-007](decisions.md#go-007-whose-context-runs-the-work),
  [who stops what](controller.md#who-stops-what)):
  - *Queued:* the job is removed for good; it never runs, and `Do` returns
    `ErrCancelled` at stage `Queued`.
  - *Running:* the work's context is cancelled and `Do` returns `ErrCancelled`
    at stage `Executing`, both at once. The caller's deadline does the same.
    The function may run on, and keeps its slot until it returns. A
    `WithExecutionTimeout` also cancels the context, but `Do` waits for the
    function.
- **After an error, the function may still be running.** Do not read variables
  it writes; `Call` returns values safely. If it uses a `ResponseWriter`, a
  stream or anything else you must give back,
  [wait for it](controller.md#wait-for-the-function-when-it-uses-something-you-must-give-back)
  before you return.
- **Nothing runs before first use** except where the name says so: a
  `Probe` starts measuring in `NewProbe`, and `ParallelWorkers` starts in
  `Run`.
- **No durable store.** Queued jobs live in memory and do not survive a
  restart (INV-14).

## Conventions

### Construction

`New*` takes the required values positionally, then typed `With*` options,
validates everything and returns `(*T, error)` before starting anything.
Every required value is a parameter, so forgetting one does not compile:
batch size and interval on the accumulator, interval and over-max policy on
the weighted accumulator, and a dynamic group's `MaxQueued(n)`. Every option
has a default ([the most used ones](#defaults)). A misplaced option does not
compile; an invalid value returns an error matching `ErrInvalidConfig` that
names it ([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type SearchLimits struct {
	PerSecond int
	Backlog   int
	MaxWait   time.Duration
}

func searchGate(l SearchLimits) (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(l.PerSecond, time.Second, limitful.SlidingWindow(),
		limitful.WithMaxQueued(l.Backlog), limitful.WithQueueWaitTimeout(l.MaxWait))
}
```

### Errors and outcomes

Every call returns `error` or `(T, error)`. A refusal by the gate is a
`*limitful.Error` whose category matches a sentinel with `errors.Is` and
whose `Stage` says where it happened. Your function's own failure is a
`*limitful.TaskError` wrapping it. Exhausted retries are a
`*limitful.RetryExhaustedError` holding every attempt. `ErrClosed` is its own
category, a rejection like `ErrQueueFull`. A job that shutdown stopped matches
both `ErrCancelled` and `ErrClosed`, its cause, and may have run in part. So
test `ErrCancelled` first: an `ErrClosed` after that was never accepted. Test for `*TaskError` first: your function's failure may wrap
any error, including one that looks like a refusal
([GO-005](decisions.md#go-005-what-crosses-the-error-boundary)).

```go
package examples

import (
	"errors"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

const statusClientClosedRequest = 499

func httpStatus(err error) int {
	if err == nil {
		return http.StatusOK
	}
	if _, ok := errors.AsType[*limitful.TaskError](err); ok {
		return http.StatusBadGateway // the dependency failed, not the gate
	}
	switch {
	case errors.Is(err, limitful.ErrCancelled):
		if errors.Is(err, limitful.ErrClosed) {
			return http.StatusServiceUnavailable // shutdown stopped it, perhaps halfway
		}
		return statusClientClosedRequest
	case errors.Is(err, limitful.ErrClosed):
		return http.StatusServiceUnavailable // never accepted: safe to send again
	case errors.Is(err, limitful.ErrQueueFull), errors.Is(err, limitful.ErrWaitingRoomFull):
		return http.StatusServiceUnavailable
	case errors.Is(err, limitful.ErrTimedOut), errors.Is(err, limitful.ErrDeadlineUnreachable):
		return http.StatusGatewayTimeout
	case errors.Is(err, limitful.ErrInvalidJobOptions), errors.Is(err, limitful.ErrAlreadyQueued):
		return http.StatusConflict
	}
	return http.StatusInternalServerError
}
```

### Cancellation and deadlines

The first argument is the caller's `context.Context`; there is no token
field. Pass the **work** context your function receives to downstream I/O,
never the captured request context. `JobOptions.Deadline` is the latest
acceptable **start**: a deadline the controller can already prove
impossible fails at once with `ErrDeadlineUnreachable`. The three stage
timeouts (`WithPreAdmissionTimeout`, `WithQueueWaitTimeout`,
`WithExecutionTimeout`) are separate options; there is no bare timeout. Work
that must finish after its caller leaves gets `context.WithoutCancel(ctx)` as
the argument of `Do` ([recipe](controller.md#finish-work-whose-caller-leaves)).

```go
package examples

import (
	"context"
	"database/sql"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func price(ctx context.Context, c limitful.JobController, db *sql.DB, sku string) (int, error) {
	job := limitful.JobOptions{Deadline: time.Now().Add(200 * time.Millisecond)} // start soon or not at all
	return limitful.CallWith(ctx, c, job, func(work context.Context) (int, error) {
		var cents int
		err := db.QueryRowContext(work, "SELECT cents FROM prices WHERE sku = $1", sku).Scan(&cents)
		return cents, err
	})
}
```

### Lifecycle and shutdown

The creator closes; borrowers never do. `Close(limitful.Drain)` runs the
backlog; `Close(limitful.CancelPending)` cancels queued jobs and the contexts
of running ones. With `WithGracefulShutdownPeriod(d)`, a drain stops waiting
after `d` and cancels what is left, queued or running; a cancel-pending close
gives running work `d` before it cancels it ([shutdown table](controller.md#shutdown)).
`Close` blocks until every function has returned and is idempotent; a later
`Close(CancelPending)` escalates a drain, never the reverse.
`Done()` is closed at the same moment for observers. New calls after close
fail with `ErrClosed`. Stop producers first, close controllers next, release
their dependencies last ([GO-008](decisions.md#go-008-how-does-shutdown-join),
[SIGTERM and Ctrl+C recipe](channels.md#shut-down-on-a-process-signal)).

```go
package examples

import (
	"context"
	"database/sql"
	"errors"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

func shutdown(ctx context.Context, srv *http.Server, gate *limitful.RateController, db *sql.DB) error {
	// 1. Accept no new requests.
	err := srv.Shutdown(ctx)
	// 2. Cancel the backlog, stop the running jobs and wait for them.
	gate.Close(limitful.CancelPending)
	// 3. Nothing uses the database any more.
	return errors.Join(err, db.Close())
}
```

### Events and snapshots

`Subscribe(buffer)` returns a `*Subscription` whose `Events` channel you
drain and whose `Stop` you defer; `WithObserver(func(Event))` is a
synchronous callback that also sees construction-time events. A full
subscription drops the new event rather than block the job, and
`sub.Dropped()` counts them; an observer never drops. `Snapshot()` returns a
detached, owner-specific struct.
Core never logs ([GO-010](decisions.md#go-010-how-do-events-reach-go-consumers)).

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func countRejections(ctx context.Context, gate *limitful.RateController, rejected func(queued int)) {
	sub := gate.Subscribe(64)
	defer sub.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-sub.Events:
			if !ok {
				return // the controller closed
			}
			if e.Kind == limitful.ItemComplete && errors.Is(e.Err, limitful.ErrQueueFull) {
				rejected(gate.Snapshot().Queued)
			}
		}
	}
}
```

### Time and test clocks

Durations are `time.Duration` and instants `time.Time`. Every timer goes
through a public `Clock` (`Now`, `AfterFunc`), injected with `WithClock`.
Most tests need nothing else: inside a `testing/synctest` bubble the default
clock is virtual. For exact stepping or simulations outside a test, use
`limitfultest.ManualClock`
([testing.md](testing.md#step-time-with-manualclock),
[GO-017](decisions.md#go-017-can-synctest-replace-clock)).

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

func TestLedgerRetryWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start, calls := time.Now(), 0
		err := limitful.RetryDo(t.Context(), func(context.Context) error {
			calls++
			return errors.New("ledger offline")
		}, limitful.WithDelay(time.Minute))
		if calls != 3 || !errors.Is(err, limitful.ErrRetryExhausted) || time.Since(start) != 2*time.Minute {
			t.Fatalf("calls=%d elapsed=%v err=%v", calls, time.Since(start), err)
		}
	})
}
```

### Adapters and packaging

Core is standard-library only. Redis, gRPC, OpenTelemetry and Prometheus are
separate modules (see [Install](#install)); HTTP middleware and transports,
`slog`, `errgroup` and `conc` are complete recipes in
[integrations.md](integrations.md). Nothing requires embedding or
implementing a Limitful base type: adapters accept the one-method
`Controller` interface.

## Defaults

The values that apply when you set nothing. Each page's options table has the
rest.

| Setting | Default |
| --- | --- |
| Queue bound of every queue owner (`WithMaxQueued`) | 1024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |
| Queue bound of a dynamic group's child | none; `MaxQueued(n)` is required ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)) |
| Full queue (`WithOverflow`) | `Reject` |
| Stage timeouts, including `WithExecutionTimeout` | none |
| `WithGracefulShutdownPeriod` | none: a drain waits without a limit, a cancel-pending close stops running work at once ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)) |
| Retry (`WithAttempts`, `WithDelay`) | 3 attempts in total, a fixed 100 ms apart, no jitter ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)) |
| What is retried (`WithShouldRetry`) | the function's own error, never a refusal ([D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)) |
| `JobOptions.Priority` | 0, in the middle of -5 to 5 |
| Adaptation, deduplication, job sharing, synchronization | off |

## Pages

| Page | Native direction in one line |
| --- | --- |
| [controller.md](controller.md) | `Do`, `Call`, `Wrap`; `JobOptions`; common options; errors and stages; cancellation and shutdown |
| [rate-controller.md](rate-controller.md) | A bounded queue in front of N in-flight calls |
| [throughput-controller.md](throughput-controller.md) | `NewThroughputController(limit, per, strategy, …)`; credits spent at launch |
| [grouped-rate-controller.md](grouped-rate-controller.md) | Static lanes with predicates; `For(input)` borrows a lane |
| [dynamic-group-controller.md](dynamic-group-controller.md) | Runtime keys; `ConcurrencyGroup` or `ThroughputGroup` per key |
| [retry-decorator.md](retry-decorator.md) | Generic `Retry`, normally outside the gate; `DeferredRetryQueue` |
| [async-accumulator.md](async-accumulator.md) | Blocking `Submit` per caller; one batch call per batch |
| [weighted-async-accumulator.md](weighted-async-accumulator.md) | The same, closed by bytes or tokens |
| [parallel-workers.md](parallel-workers.md) | Recurring work with a sampled worker count; blocking `Run` |
| [adaptive-capacity-policy.md](adaptive-capacity-policy.md) | Proposes the limit in force, below your hard ceiling |
| [probe.md](probe.md) | A retained reading with freshness; `ProbeFactory` shares a scheduler |
| [synchronization-provider.md](synchronization-provider.md) | A small interface; `provider.Scope(name)` |
| [redis-synchronization.md](redis-synchronization.md) | The `go/redis` module over your go-redis client |
| [observability.md](observability.md) | Subscriptions, observers, snapshots, OTel and Prometheus modules |
| [integrations.md](integrations.md) | `net/http`, gRPC, `errgroup`, `conc`, `slog` |
| [channels.md](channels.md) *(Go only)* | Fan-out over many inputs, pipelines, `iter.Seq2`, completion broadcast |
| [testing.md](testing.md) | `synctest`, `limitfultest.ManualClock`, latches instead of sleeps |
| [decisions.md](decisions.md) · [research.md](research.md) · [dx-review.md](dx-review.md) | Why it looks like this |

## Names across bindings

Concept names never change; casing and the Go idiom do. The
[TypeScript](../../typescript/v1/README.md) and [C#](../../csharp/v1/README.md)
guides describe their own surfaces; a dash means that guide has no published
shape for the concept. Every Go deviation links its decision.

| Concept | TypeScript | C# | Go | Decision |
| --- | --- | --- | --- | --- |
| Create a controller | `createRateController({ concurrency, maxQueued })` | `RateController.Create(...)`, `RateLimiter.Create(...)` | `limitful.NewRateController(8, limitful.WithMaxQueued(100))` | [GO-002](decisions.md#go-002-who-owns-the-budget), [GO-004](decisions.md#go-004-how-are-settings-validated) |
| Submit one job | — (call the wrapper) | `RunAsync(input, ct)` | `c.Do(ctx, fn)`; `limitful.Call(ctx, c, fn)` for a value (deviation: `run` → `Do`, the Go idiom) | [GO-001](decisions.md#go-001-how-do-i-run-a-job) |
| Bind a function | `controller.wrap(task, { name, deduplicateBy })` | `limiter.Wrap(fn, name)` | `limitful.Wrap(limitful.Named(c, "charge"), fn, limitful.WithDeduplicateBy(key))`; `WrapDo` for error-only; `WithShareJobBy(key)` joins a running duplicate; the name reaches events as `Event.TaskName` | [GO-001](decisions.md#go-001-how-do-i-run-a-job), [GO-019](decisions.md#go-019-how-is-an-operation-named) (deviation: the name is a view, `Named`, not a wrap option) |
| Application input | One readonly object | One reference-type input | The function's own arguments, captured; one generic `I` for `Wrap` and routing | [GO-003](decisions.md#go-003-what-is-application-input) |
| Per-call envelope | `CallOptions` | `JobOptions` | `limitful.JobOptions{ID, Priority, Cost, Deadline}` with `DoWith`, `CallWith` | [GO-004](decisions.md#go-004-how-are-settings-validated) |
| Caller cancellation | `signal: AbortSignal` | `CancellationToken` | First argument `ctx context.Context`; the work's context derives from it | [GO-007](decisions.md#go-007-whose-context-runs-the-work) |
| Latest start (deadline) | `startDeadline` | `Deadline` | `JobOptions.Deadline time.Time` | Contract name |
| Queue full | `queue-full` | `QueueFullError` | `limitful.ErrQueueFull` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Waiting room full | `waiting-room-full` | `WaitingRoomFullError` | `limitful.ErrWaitingRoomFull` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Deadline unreachable | `deadline-unreachable` | — | `limitful.ErrDeadlineUnreachable` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Timed out, with stage | `timed-out` + `stage` | `TimedOutError(Stage)` | `*limitful.Error` matching `ErrTimedOut`; `Stage` is `PreAdmission`, `QueueWait` or `Execution` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Cancelled, with stage | `cancelled` + `stage` | `CancelledError(Stage)` | `*limitful.Error` matching `ErrCancelled` and the context cause; `Stage` is `PreAdmission`, `Queued` or `Executing` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Already queued | `already-queued` | `AlreadyQueuedError` | `limitful.ErrAlreadyQueued` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Invalid job options | `invalid-call-options` | `InvalidJobOptionsError(Reason)` | `limitful.ErrInvalidJobOptions` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Controller closed | `controller-closed` | `CancelledError(Shutdown)` | `limitful.ErrClosed`, its own rejection category; a job stopped by shutdown is `ErrCancelled` caused by `ErrClosed` | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Task failure | `task-threw` with `cause` | `TaskFailedError(Cause)` | `*limitful.TaskError{Err}`; a recovered panic is `*limitful.PanicError` inside it | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Retry exhausted | `RetryExhaustedError` | — | `*limitful.RetryExhaustedError` matching `ErrRetryExhausted`; `Unwrap() []error` over every attempt | [GO-005](decisions.md#go-005-what-crosses-the-error-boundary) |
| Overflow | `overflow: { type: "wait", maxWaiting }` | `Overflow.Wait` | `limitful.WithOverflow(limitful.Wait)` plus `limitful.WithMaxWaiting(n)`; `Reject` by default; `UnboundedWait` explicitly gives up the waiting-room bound | [GO-004](decisions.md#go-004-how-are-settings-validated) |
| Shutdown modes | `close({ mode: "drain" \| "cancel-pending" })` | `StopAsync(ShutdownMode.CancelPending)` | `Close(limitful.Drain)`, `Close(limitful.CancelPending)`, which also escalates a drain; `WithGracefulShutdownPeriod(d)`; `Done()` | [GO-008](decisions.md#go-008-how-does-shutdown-join) |
| Advisory queries | `canStartNow`, `estimateStart` | `CanStartNow`, `EstimatedStartAt` | `CanStartNow(job) bool`, `EstimatedStartAt(job) (StartEstimate, bool)` | Contract names |
| Snapshot | `snapshot()` | `Snapshot()` | `Snapshot()` returning an owner-specific struct (`RateSnapshot`, …) | Contract name |
| Events | `subscribe(listener)` → unsubscribe | .NET events | `Subscribe(buffer)` → `*Subscription{Events, Stop}`; `WithObserver(func(Event))`; `Event.TaskName` carries the `Named` operation | [GO-010](decisions.md#go-010-how-do-events-reach-go-consumers) |
| Clock and test clock | `clock` | `TimeProvider`, `FakeTimeProvider` | `limitful.Clock` via `WithClock`; `limitfultest.ManualClock`; `testing/synctest` | [GO-017](decisions.md#go-017-can-synctest-replace-clock) |
| Durations | branded milliseconds | `TimeSpan` | `time.Duration`, `time.Time` | Language type |
| Static group routing | `groupBy` selector | `GroupBy` | `limitful.NewGroup(name, concurrency, match, limitful.MaxQueued(n))`; `c.For(input).Do(ctx, fn)` | [GO-003](decisions.md#go-003-what-is-application-input), [D-255](../../decisions.md#d-255-go-static-groups-are-built-with-newgroup) |
| Dynamic group policy | `configureGroup` → `{ limit, per }` | typed group options | One `GroupConfig` for every key, `ConcurrencyGroup(limit, MaxQueued(n), …)` or `ThroughputGroup(limit, per, strategy, MaxQueued(n), …)`; `NewDynamicGroupControllerFunc` takes `configureGroup func(K) GroupConfig` for a policy per key | [GO-004](decisions.md#go-004-how-are-settings-validated), [GO-020](decisions.md#go-020-how-is-a-dynamic-groups-policy-given) (deviation: a value for the common case, a second constructor for per-key policy) |
| Awaited retry | `withRetry(fn, { attempts })` | — | `limitful.Retry(ctx, fn, limitful.WithAttempts(n), limitful.WithDelay(d))`; `RetryDo` | [GO-006](decisions.md#go-006-where-does-retry-sit), [GO-004](decisions.md#go-004-how-are-settings-validated) |
| Deferred retry | `createDeferredRetryQueue` | — | `limitful.NewDeferredRetryQueue(terminal, …)`; `Submit(ctx, fn)` | [GO-006](decisions.md#go-006-where-does-retry-sit) |
| Accumulator submit | `submit(item)` | — | `a.Submit(ctx, item) (O, error)`; non-blocking `a.Enqueue(ctx, item) (*Receipt[O], error)` | [GO-012](decisions.md#go-012-how-should-batching-reply) |
| Weighted over-max policy | `overMax` (`reject`, `run-alone`) | — | A positional `limitful.OverMaxReject` or `limitful.OverMaxRunAlone` (type-prefixed: a bare `Reject` is the overflow policy) | [GO-013](decisions.md#go-013-is-weighted-batching-just-an-option), [GO-004](decisions.md#go-004-how-are-settings-validated) |
| ParallelWorkers | omitted (D-216) | `ParallelWorkers.Start(...)` | `limitful.NewParallelWorkers(work, maxWorkers, …)`; blocking `Run(ctx)` | [GO-011](decisions.md#go-011-does-go-need-parallelworkers) |
| Probe | `createProbe(read, { every })`, `ProbeScheduler` | `Probe`, `ProbeFactory` | `limitful.NewProbe(read, every, …)`; `Current()`, `Snapshot()`, `History()`, `Changed()`; `NewProbeFactory`; TypeScript's `timeout` is `WithRefreshTimeout`, as in Rust and Python | [GO-014](decisions.md#go-014-should-probe-stream-readings) (deviation: `timeout` → `WithRefreshTimeout`, never a bare timeout) |
| Fan-out over many inputs | — | `SelectControlled` | `for r := range limitful.Map(ctx, c, workers, inputs, fn)` yielding `MapResult[I, O]` ([channels.md](channels.md#fan-out-over-many-inputs)); `iter.Seq2` for lazy reads | [GO-015](decisions.md#go-015-what-should-carry-many-results) |
| SynchronizationProvider | `SynchronizationProvider`, `scope(name)` | `SynchronizationProvider` | interface `limitful.SynchronizationProvider`; `p.Scope(name)` with `WithSynchronization` | Contract name |
| Redis | `createRedisSynchronization`, … | `RedisSynchronization.Create(...)` | `lfredis.NewRedisHealthcheck`, `NewRedisSynchronization`, `NewLooseRedisSynchronization` in `go/redis` | [GO-016](decisions.md#go-016-which-integrations-live-in-core) |

## Siblings

The same twelve everyday operations in three v1 bindings
([Rust](../../rust/v1/README.md), [Python](../../python/v1/README.md); the
sibling folders are written in parallel). Rust and Python cells are copied from
those READMEs as of this revision. Behavior is identical; only the spelling is
native.

| Operation | Rust | Go | Python |
| --- | --- | --- | --- |
| Create | `RateController::builder(8).max_queued(100).build()?` | `limitful.NewRateController(8, limitful.WithMaxQueued(100))` | `RateController(8, max_queued=100)` |
| Run one job | `limit.run(async { .. }).await` | `c.Do(ctx, fn)`; `limitful.Call(ctx, c, fn)` for a value | `await controller.run(fn, *args)` |
| Wrap a function | `limit.wrap(f).name("charge")`, then `.call(input)` | `limitful.Wrap(limitful.Named(c, "charge"), fn)` | `controller.wrap(fn, name="charge")` or `@controller.wrap(...)` |
| Job options | `limit.run_with(JobOptions::new().priority(5).deadline(StartDeadline::within(d)), fut)` | `c.DoWith(ctx, limitful.JobOptions{Priority: 5, Deadline: t}, fn)`; `CallWith` for a value | `await controller.run(fn, x, priority=5, deadline=0.5)` |
| Match an error | `match` on `Err(Error::QueueFull)`, `Err(Error::Task(e))`, … | `errors.Is(err, limitful.ErrQueueFull)`; `errors.AsType[*limitful.TaskError](err)` | `except QueueFullError:`, or `match await capture(...)` |
| Retry | `Retry::attempts(3).delay(d).run(\|\| limit.run(..))` | `limitful.Retry(ctx, fn, limitful.WithDelay(d))` | `@limitful.retry(attempts=3, delay=0.2)` above `wrap` |
| Close | `limit.close(Shutdown::Drain)`, then `limit.closed().await` | `c.Close(limitful.Drain)` (blocks); `<-c.Done()` | `await controller.aclose(mode="drain")`, or `async with` |
| Subscribe to events | `limit.subscribe(\|event\| ..)` → `Subscription` | `sub := c.Subscribe(64)`; `defer sub.Stop()`, or `limitful.WithObserver(fn)` | `with controller.subscribe(listener):` |
| Snapshot | `limit.snapshot()` | `c.Snapshot()` | `controller.snapshot()` |
| Test clock | `#[tokio::test(start_paused = true)]`, or `.clock(ManualClock::new())` | `synctest.Test(t, ..)`, or `limitful.WithClock(limitfultest.NewManualClock(t0))` then `clock.Advance(d)` | `clock=ManualClock()`, then `await clock.advance(seconds)` |
| Accumulator submit | `acc.submit(item).await` | `a.Submit(ctx, item)`; `a.Enqueue(ctx, item)` for a receipt | `await acc.submit(item)` |
| Fan-out over many inputs | `stream::iter(items).map(\|x\| limit.run(work(x))).buffer_unordered(n)` | `for r := range limitful.Map(ctx, c, 16, inputs, fn)` | `async with controller.map(fn, items) as results:` |

A retry with no settings makes three attempts 100 ms apart in every binding.
All three cap fan-out with a fixed number of outstanding submissions: Rust with
the standard `buffer_unordered`, Go and Python with a library helper.

## More

- [decisions.md](decisions.md): the 20 Go decision records and the
  [owner decisions](decisions.md#owner-decisions).
- [research.md](research.md): verified precedents behind them.
- [dx-review.md](dx-review.md): independent developer-experience review rounds.
- The [neutral contract](../../architecture.md) owns behavior; `Undecided`
  means no portable default has been chosen.
