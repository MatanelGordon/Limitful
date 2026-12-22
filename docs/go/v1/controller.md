# One gate, one outcome

`Controller` is the small interface accepted by `Call`, `Wrap` and protocol
adapters. Its only method is `Do(context.Context, func(context.Context) error) error`.
`JobController` embeds `Controller` and adds `DoWith(context.Context, JobOptions, func(context.Context) error) error`.
Concrete rate and throughput gates expose both,
queries, shutdown and observation. [Static](grouped-rate-controller.md) and
[dynamic](dynamic-group-controller.md) controllers bind routing input with
`For(input)` before use. A view borrows its owner and submits on each call.
The `*GroupGate` that `For` returns and the view that [`Named`](#name-an-operation)
returns are both `JobController`s, so `Call`, `CallWith`, `Wrap` and `Map`
accept them like any gate.

## One job, a value or a reusable function

The same database budget can guard unrelated operations. A wrapped function
has the original `func(context.Context, I) (O, error)` signature. Plain `Call`
works even if the operation takes several arguments.

```go
package examples

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func email(ctx context.Context, c limitful.Controller, db *sql.DB, id int) (string, error) {
	return limitful.Call(ctx, c, func(work context.Context) (string, error) {
		var address string
		err := db.QueryRowContext(work, "SELECT email FROM users WHERE id = $1", id).Scan(&address)
		return address, err
	})
}

func directory(c limitful.Controller, lookup func(context.Context, int) (string, error)) func(context.Context, int) (string, error) {
	return limitful.Wrap(c, lookup, limitful.WithDeduplicateBy(func(id int) string {
		return fmt.Sprint(id)
	}))
}
```

Only queued keys collide. Each wrapper owns a namespace; invoking another
wrapper with the same key is independent. `ErrAlreadyQueued` rejects a
duplicate instead of joining the original. Neither `ID` nor deduplication
makes a payment idempotent. Don't wrap an already gated function in the same
gate: with one slot the outer call would wait for itself.

`WrapDo` accepts `func(context.Context, I) error` and returns that same
shape. Both wrappers accept `...WrapOption[I]`. If metadata changes per
job, use `CallWith` on a `JobController` instead. Here a handler can opt
into the caller's deadline as a latest **start** without passing it to I/O.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func quote(ctx context.Context, c limitful.JobController, load func(context.Context) (int, error)) (int, error) {
	job := limitful.JobOptions{ID: "quote-4"}
	if deadline, ok := ctx.Deadline(); ok {
		job.Deadline = deadline
	}
	return limitful.CallWith(ctx, c, job, load)
}
```

## Name an operation

One budget often serves several operations. `limitful.Named(c, "charge")`
returns a borrowed view of `c` whose jobs carry `"charge"` as
`Event.TaskName`, so one collector can split a shared budget's events by
operation. It is the Go shape of the contract's per-wrapper `name`
([GO-019](decisions.md#go-019-how-is-an-operation-named)): wrap the view, or
call `Do` on it directly. The view shares the owner's slots, queue and
shutdown; it is not another budget, and it has no `Close`.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Ledger struct {
	Read  func(context.Context, string) (int, error)
	Write func(context.Context, string) error
}

func instrumented(db limitful.JobController, raw Ledger) Ledger {
	return Ledger{
		Read: limitful.Wrap(limitful.Named(db, "ledger-read"), raw.Read),
		Write: limitful.WrapDo(limitful.Named(db, "ledger-write"), raw.Write,
			limitful.WithDeduplicateBy(func(account string) string { return account })),
	}
}
```

Deduplication needs a key per input, so it exists only on `Wrap` and
`WrapDo`. A `Do` caller that wants `ErrAlreadyQueued` wraps the function once
instead.

## Per-call settings

Supply a `JobOptions` value only when needed. Deadlines bound **start**,
not finish. A priority function can be evaluated by the caller before `DoWith`.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func export(ctx context.Context, c *limitful.ThroughputController, write func(context.Context) error) error {
	job := limitful.JobOptions{
		ID:       "export-42",
		Cost:     new(2),
		Deadline: time.Now().Add(500 * time.Millisecond),
	}
	return c.DoWith(ctx, job, write)
}
```

| Field | Type | Default | Meaning |
| --- | --- | --- | --- |
| `ID` | `string` | generated if empty | Correlation only |
| `Priority` | `int` | neutral zero | Bounded bands; FIFO within a band |
| `Cost` | `*int` | nil, one unit | Positive credits; any explicit value rejected by concurrency gates |
| `Deadline` | `time.Time` | zero, absent | Reject proven impossibility now; check again at launch |
| First argument | `context.Context` | required | Use `context.Background()` for no caller cancellation |

Options are evaluated once and copied. Zero, negative, impossible and
out-of-range costs fail; never truncate or round. The portable numeric range,
band count and choice of aging or weighted fairness are
[Undecided](../../subsystems/controller-contract.md#open-items). Strict priority
can starve ordinary jobs and never bypasses a limit.

## Admission without reservation

`CanStartNow(JobOptions) bool` and `EstimatedStartAt(JobOptions) (StartEstimate, bool)`
are nonblocking, advisory reads. Don't reject on a statistical guess. Only a
computed time is suitable for advising an upstream caller when to retry.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func nextStart(c *limitful.ThroughputController) (time.Time, bool) {
	job := limitful.JobOptions{}
	if c.CanStartNow(job) {
		return time.Now(), true
	}
	estimate, ok := c.EstimatedStartAt(job)
	if !ok || estimate.Kind != limitful.EstimateComputed {
		return time.Time{}, false
	}
	return estimate.At, true
}
```

An estimate has `At time.Time` and `Kind` (`EstimateComputed` or `EstimateStatistical`).
Busy rate gates generally return absence. A positive answer can go stale
before submission. No query claims a slot or performs remote I/O.

## Common options and defaults

`NewRateController(concurrency int, options ...RateOption)` and
`NewThroughputController(limit int, per time.Duration, strategy ThroughputStrategy,
options ...ThroughputOption)` return concrete pointers and `error`. Shared
options implement both interfaces. A constructor returns `ErrInvalidConfig`
with the option name for an invalid setting. The last value of the
same option wins; contradictory options still fail. No mutable config escapes.

**`WithMaxQueued` is optional.** Every queue is finite: without it the bound
is 1024 ([GO-004](decisions.md#go-004-how-are-settings-validated)). A dynamic
group's child is the exception: the key cap multiplies its bound, so
`ConcurrencyGroup` and `ThroughputGroup` take it as a required parameter
([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)). Set it when you know your service's numbers
([sizing](#sizing-the-bounds)); an invalid value fails `New` at startup with
`ErrInvalidConfig` naming `WithMaxQueued`.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func searchGate(concurrency, backlog int) (*limitful.RateController, error) {
	c, err := limitful.NewRateController(concurrency, limitful.WithMaxQueued(backlog))
	if errors.Is(err, limitful.ErrInvalidConfig) {
		return nil, fmt.Errorf("search gate settings: %w", err)
	}
	return c, err
}
```

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithMaxQueued` | `int` | 1024 ([queue defaults](../../subsystems/queue-and-admission.md#defaults)) | Always finite; zero and negative values fail `New` |
| `WithOverflow` | `Overflow` | `Reject` | `Wait` requires `WithMaxWaiting`; `UnboundedWait` explicitly forfeits the waiting-room memory guarantee |
| `WithMaxWaiting` | `int` | absent | Positive outside bound; invalid unless `Wait` |
| `WithPreAdmissionTimeout` | `time.Duration` | absent | Time outside a full queue |
| `WithQueueWaitTimeout` | `time.Duration` | absent | Time queued before launch |
| `WithExecutionTimeout` | `time.Duration` | none | Signals running work, not a forced kill |
| `WithClock` | `Clock` | system | [Time and wake-ups](testing.md) |
| `WithSynchronization` | `SynchronizationScope` | none | [Coordination](synchronization-provider.md) |
| `WithObserver` | `func(Event)` | none | [Raw events](observability.md) |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | off | [Policy](adaptive-capacity-policy.md) |
| `WithDeduplicateBy` on `Wrap` | `func(I) string` | off | Queued duplicates only |

When both bounds fill, reject the newcomer with `ErrWaitingRoomFull`. An
existing waiter's timer instead returns `ErrTimedOut` at `PreAdmission`.
Size both bounds from retained memory per request and tolerable backlog,
not CPU count. Admission waiters have no FIFO
guarantee. Never drop the oldest. The
[queue contract](../../subsystems/queue-and-admission.md#open-items) leaves
arbitration of simultaneous claims and the fate of existing outside waiters
on shutdown **Undecided**; there is still exactly one outcome.

### Sizing the bounds

The bounds are not guesses about the library; they describe your
service. Start from these and adjust from `Snapshot()` under real load.

| Setting | Start from | Example |
| --- | --- | --- |
| `concurrency` | What the dependency tolerates: pool size, vendor limit, cores | A 20-connection pool shared by two services: 10 |
| `WithMaxQueued` | `concurrency × tolerable wait ÷ mean job latency` | 10 slots, 2 s tolerable wait, 100 ms per query: 200 |
| `WithMaxWaiting` | Memory you accept for callers blocked outside a full queue ÷ memory each retains | 64 MiB ÷ 256 KiB per request body: 256 |
| `WithQueueWaitTimeout` | The caller's own patience, below its upstream timeout | Client times out at 5 s: 2 s |
| `WithExecutionTimeout` | A little above the dependency's p99.9 latency | p99.9 of 800 ms: 2 s |
| Accumulator `maxBatchSize` | The bulk statement's parameter or payload limit | PostgreSQL's 65535 parameters ÷ 4 columns: 16383, or less for latency |
| Accumulator `interval` | Latency you accept adding to the first row of a batch | 10 ms |
| Retry `attempts`, `backoff` | The dependency's recovery time and your caller's deadline | 3 attempts, `FixedBackoff(200 * time.Millisecond)`, inside a 2 s budget |

A queue larger than `concurrency × tolerable wait ÷ latency` only holds
callers who will time out anyway; a smaller one rejects work you could have
served.

## Recognize the source before the cause

Direct controller failures are `*limitful.Error` (`Kind error`, `Stage Stage`,
`JobID string`, `Cause error`). `Is` matches the category; `Unwrap` exposes
the cause. A callback failure is `*limitful.TaskError{Err: cause}` and
unwraps to it. A recovered user panic supplies `*PanicError` with `Value any`
and `Stack []byte`. A non-nil error from `Call` means the value is discarded.

This classifier expects the **direct** result, before adding application
wrapping. A domain error wrapping `ErrQueueFull` isn't a rejection by this gate.

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func explain(err error) string {
	switch e := err.(type) {
	case nil:
		return "complete"
	case *limitful.TaskError:
		return fmt.Sprintf("operation failed: %v", e.Err)
	case *limitful.Error:
		switch {
		case errors.Is(e, limitful.ErrClosed):
			return "owner shutting down"
		case errors.Is(e, limitful.ErrCancelled), errors.Is(e, limitful.ErrTimedOut):
			return fmt.Sprintf("stopped at %s: %v", e.Stage, e)
		case errors.Is(e, limitful.ErrQueueFull), errors.Is(e, limitful.ErrWaitingRoomFull):
			return "capacity exhausted"
		case errors.Is(e, limitful.ErrDeadlineUnreachable):
			return "cannot start in time"
		case errors.Is(e, limitful.ErrAlreadyQueued):
			return "duplicate waiting"
		case errors.Is(e, limitful.ErrInvalidJobOptions), errors.Is(e, limitful.ErrContractViolation):
			return fmt.Sprintf("fix submission: %v", e)
		}
	}
	return err.Error()
}
```

Use `errors.AsType` through `%w` wrappers and [retry trees](retry-decorator.md).
It searches causes too. Caller cancellation matches `ErrCancelled` and the
context cause, including `context.Canceled` or `context.DeadlineExceeded`
as applicable. A controller timer matches `ErrTimedOut`, not caller cancellation.

`ErrClosed` is its own category: a submission after shutdown began is a
rejection, like `ErrQueueFull`, and does **not** match `ErrCancelled`. A job
that was already queued when `Close(CancelPending)` ran is a cancellation:
`ErrCancelled` at stage `Queued`, with `ErrClosed` as its cause, so
`errors.Is(err, limitful.ErrClosed)` answers "was shutdown the reason?" for
both. Map `ErrClosed` to "the server is leaving" (HTTP 503, gRPC
`Unavailable`), never to a client-side status.

**Nested gates.** When one gate's callback calls another gate, the inner
refusal is the outer callback's error, so it reaches you as
`*TaskError{Err: *limitful.Error}`. A type switch on the outer result would
call an inner `ErrQueueFull` a task failure. Classify nested results with
`errors.Is`, which searches the whole chain, and give `Retry` an explicit
predicate rather than retrying every "ordinary failure".

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func fetchPaced(ctx context.Context, pace, pool limitful.Controller, get func(context.Context) error) (busy bool, err error) {
	err = pace.Do(ctx, func(work context.Context) error { return pool.Do(work, get) })
	busy = errors.Is(err, limitful.ErrQueueFull) || errors.Is(err, limitful.ErrWaitingRoomFull)
	return busy, err
}
```

| When | Timeout `Stage` | Cancellation `Stage` | What happens |
| --- | --- | --- | --- |
| Outside queue | `PreAdmission` (`pre-admission`) | `PreAdmission` | Never admitted |
| Queued | `QueueWait` (`queue-wait`) | `Queued` (`queued`) | Removed permanently |
| Running | `Execution` (`execution`) | `Executing` (`executing`) | Timer signals work; the caller's deadline also signals it; caller cancellation only discards the eventual result |

## Who stops what?

At launch `Do` derives the work context from `context.WithoutCancel(ctx)`,
re-armed with the caller's deadline when it has one, plus the execution
timer. It expires at whichever comes first. Pass **that** context to
downstream calls. A task ignoring its execution signal keeps its slot until
it returns. When the execution timer fires, any error the callback then
returns is reported as `ErrTimedOut` at `Execution` (with the callback's
error as `Cause`); a callback that still returns `nil` succeeds and its value
is kept, as the neutral flow says.

The work context keeps the caller's deadline but not its cancellation
([GO-007](decisions.md#go-007-whose-context-runs-the-work)): a closed browser
tab does not abort a payment halfway, and a request that must answer within
200 ms does not leave its query running after that. When the caller's
deadline passes or the caller cancels while the job runs, `Do` still waits
for the callback, then returns `ErrCancelled` at `Executing` and discards the
value. Work that must outlive the request's deadline is given a context
without one.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

// settle must finish even if the request that started it times out.
func settle(ctx context.Context, c limitful.Controller, pay func(context.Context) error) error {
	return c.Do(context.WithoutCancel(ctx), pay)
}
```

`context.WithoutCancel` here also gives up removing the job while it is
queued, so pair it with `WithQueueWaitTimeout` on the gate.

The owner's `Close(mode ShutdownMode)` blocks until running work has
returned. `Drain` completes the backlog; `CancelPending` cancels queued calls
but does not interrupt running callbacks. Close is idempotent, and every call
waits for the shutdown in progress. A `Close(CancelPending)` during a drain
escalates it: the jobs still queued are cancelled and running ones finish. A
`Close(Drain)` after cancel-pending changes nothing
([GO-008](decisions.md#go-008-how-does-shutdown-join)). New calls fail with `ErrClosed`. `Done() <-chan struct{}`
closes after cleanup. Waiting on `Done()` after `Close` returns is redundant.
Never close from the callback being joined.

See [the shared contract](../../subsystems/controller-contract.md),
[GO-007](decisions.md#go-007-whose-context-runs-the-work) and
[deterministic cancellation tests](testing.md).
