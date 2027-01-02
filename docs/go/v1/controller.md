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
duplicate instead of joining the original. The option needs one of Limitful's
own controllers, or a [`Named`](#name-an-operation) view of one: with any other
`Controller`, every call returns `ErrInvalidConfig`. Neither `ID` nor deduplication
makes a payment idempotent. To join the original instead, [share the job](#share-one-job-between-identical-calls).
Don't wrap an already gated function in the same gate: with one slot the
outer call would wait for itself.

`WrapDo` accepts `func(context.Context, I) error` and returns that same
shape. Both wrappers accept `...WrapOption[I]`. If metadata changes per
job, use `CallWith` on a `JobController` instead. Here the caller's deadline,
which already bounds the running work, also becomes the latest **start**, so a
request that cannot start in time is refused before it waits.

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

## Share one job between identical calls

A burst of identical reads should cost one call. With `WithShareJobBy`, a
call whose key matches a queued or running job joins that job instead of
submitting its own ([D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls),
[D-251](../../decisions.md#d-251-the-coalescing-key-option-is-named-sharejobby)).

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Settings struct {
	Theme string
	Beta  bool
}

func tenantSettings(c limitful.Controller, load func(context.Context, string) (Settings, error)) func(context.Context, string) (Settings, error) {
	return limitful.Wrap(c, load, limitful.WithShareJobBy(func(tenant string) string { return tenant }))
}
```

- There is one queue entry, one slot, one execution and one outcome. A failure
  reaches every caller too; it is not retried once per caller. Each join emits
  `CallCoalesced` with the shared job's ID.
- Nothing is cached. Once the job has its outcome, the next call starts a new
  one.
- Once `Close` has begun, every new call gets `ErrClosed`, even if a job with its
  key still runs. Calls that joined before keep waiting for that job.
- Every caller receives the same value, so treat it as read-only. The job sees
  the input and the context values of the call that started it, so the key must
  cover everything the result depends on, including a tenant or user taken
  from the context. Use it for reads, never for a payment.
- Each caller keeps its own context ([D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation)).
  One that is cancelled or runs out of time leaves alone with `ErrCancelled`,
  even the one that started the job: the job has neither its cancellation nor
  its deadline. When the last caller leaves, the job is cancelled, and the next
  call starts a new one.
- A wrapped function has no `JobOptions`, so a shared call has no priority,
  cost, ID or latest start. To bound one caller's wait, give its context a
  deadline.
- `WithShareJobBy` and `WithDeduplicateBy` answer the same question
  differently, and both need Limitful's own controllers. A wrapper with both,
  or on any other `Controller`, returns `ErrInvalidConfig` from every call,
  because `Wrap` itself has no error result.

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
| `Priority` | `int` | zero | -5 to 5, higher first; values outside count as the nearest bound |
| `Cost` | `*int` | nil, one unit | Positive credits; any explicit value rejected by concurrency gates |
| `Deadline` | `time.Time` | zero, absent | Reject proven impossibility now; check again at launch |
| First argument | `context.Context` | required | Use `context.Background()` for no caller cancellation |

Options are evaluated once and copied. Zero, negative, impossible and
out-of-range costs fail; never truncate or round. The portable numeric range
is [Undecided](../../subsystems/controller-contract.md#open-items).

The 11 priority bands are the same as in C# and TypeScript. Jobs of equal
priority start in submission order, and every eighth start goes to the oldest
queued job of any band, so urgent work cannot starve the rest. Priority never
bypasses a limit.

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

A throughput gate computes the time by playing through the start of every job
ahead. It reports absence behind more than 512 queued jobs, and with a full
queue. Behind hundreds of jobs one call takes about 0.1 ms and holds up
submissions meanwhile, so do not ask for every request you reject under load.
The estimate ignores the job's own `Deadline` and `WithQueueWaitTimeout`:
compare the time with them yourself.

## Common options and defaults

`NewRateController(concurrency int, options ...RateOption)` and
`NewThroughputController(limit int, per time.Duration, strategy ThroughputStrategy,
options ...ThroughputOption)` return concrete pointers and `error`. Shared
options implement both interfaces. A constructor returns `ErrInvalidConfig`
with the option name for an invalid setting. The last value of the
same option wins; contradictory options still fail. No mutable config escapes.

**`WithMaxQueued` is optional.** Every queue is finite: without it the bound
is 1024 ([GO-004](decisions.md#go-004-how-are-settings-validated)). Set it
when you know your service's numbers ([sizing](#sizing-the-bounds)); an
invalid value fails `New` at startup with `ErrInvalidConfig` naming
`WithMaxQueued`. Only a dynamic group's child has no default: its bound is a
[required `MaxQueued(n)`](dynamic-group-controller.md#options-and-defaults).
With `WithSynchronization` a queue
[can hold more than its bound](synchronization-provider.md#how-it-behaves).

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
| `WithExecutionTimeout` | `time.Duration` | none | Cancels the work's context, not a forced kill |
| `WithGracefulShutdownPeriod` | `time.Duration` | none | Time running work gets to finish after the first [`Close`](#shutdown) |
| `WithClock` | `Clock` | system | [Time and wake-ups](testing.md) |
| `WithSynchronization` | `SynchronizationScope` | none | [Coordination](synchronization-provider.md) |
| `WithObserver` | `func(Event)` | none | [Raw events](observability.md) |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | off | [Policy](adaptive-capacity-policy.md); `Warnings()` reports a setup that makes no sense |
| `WithDeduplicateBy` on `Wrap` | `func(I) string` | off | Rejects a queued duplicate |
| `WithShareJobBy` on `Wrap` | `func(I) string` | off | [Joins](#share-one-job-between-identical-calls) a queued or running duplicate |

When both bounds fill, reject the newcomer with `ErrWaitingRoomFull`. An
existing waiter's timer instead returns `ErrTimedOut` at `PreAdmission`.
Size both bounds from retained memory per request and tolerable backlog,
not CPU count. Admission waiters have no FIFO
guarantee, and a shutdown rejects them with `ErrClosed` in both modes. Never
drop the oldest. The [queue contract](../../subsystems/queue-and-admission.md#open-items)
leaves arbitration of simultaneous claims **Undecided**; there is still
exactly one outcome.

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
| `WithGracefulShutdownPeriod` | Your host's kill deadline, minus time to close what comes after | Killed after 30 s: 20 s |
| Accumulator `maxBatchSize` | The bulk statement's parameter or payload limit | PostgreSQL's 65535 parameters ÷ 4 columns: 16383, or less for latency |
| Accumulator `interval` | Latency you accept adding to the first row of a batch | 10 ms |
| Retry `WithAttempts`, `WithDelay` | The dependency's recovery time and your caller's deadline | 3 attempts, 200 ms apart, inside a 2 s budget |

A queue larger than `concurrency × tolerable wait ÷ latency` only holds
callers who will time out anyway; a smaller one rejects work you could have
served.

## Recognize the source before the cause

Direct controller failures are `*limitful.Error` (`Kind error`, `Stage Stage`,
`JobID string`, `Cause error`). `Is` matches the category; `Unwrap` exposes
the cause. A callback failure is `*limitful.TaskError{Err: cause}` and
unwraps to it. A recovered user panic supplies `*PanicError` with `Value any`
and `Stack []byte`. With a non-nil error `Call` returns the zero value.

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
		case errors.Is(e, limitful.ErrCancelled), errors.Is(e, limitful.ErrTimedOut):
			return fmt.Sprintf("stopped at %s: %v", e.Stage, e)
		case errors.Is(e, limitful.ErrClosed): // after ErrCancelled, which may match both
			return "never accepted: owner shutting down"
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
that [shutdown](#shutdown) stopped is a cancellation: `ErrCancelled` at
`Queued` or `Executing`, with `ErrClosed` as its cause, so
`errors.Is(err, limitful.ErrClosed)` answers "was shutdown the reason?" for
both. Test `ErrCancelled` first when you must tell a job that was stopped,
perhaps halfway, from one that was never accepted. Map both to "the server is
leaving" (HTTP 503, gRPC `Unavailable`), never to a client-side status.

**Nested gates.** When one gate's callback calls another gate, the inner
refusal is the outer callback's error, so it reaches you as
`*TaskError{Err: *limitful.Error}`. A type switch on the outer result would
call an inner `ErrQueueFull` a task failure. Classify nested results with
`errors.Is`, which searches the whole chain. An inner refusal is still a
refusal to [`Retry`](retry-decorator.md#what-is-retried), which does not repeat
it by default.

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

`Stage` says where it ended, with different names for a timeout and a
cancellation. Running work has two: `Execution` is a **timeout**, reported after
the function returned; `Executing` is a **cancellation**, reported while it may
still run.

| When | Timeout `Stage` | Cancellation `Stage` | What happens |
| --- | --- | --- | --- |
| Outside queue | `PreAdmission` (`pre-admission`) | `PreAdmission` | Never admitted |
| Queued | `QueueWait` (`queue-wait`) | `Queued` (`queued`) | Removed for good, never runs |
| Running | `Execution` (`execution`) | `Executing` (`executing`) | The function is called, and its context is cancelled. [Who stops what?](#who-stops-what) |

## Who stops what?

Your function runs on a goroutine of its own, with a context derived from the
one you gave `Do`: same values, same cancellation, same deadline
([GO-007](decisions.md#go-007-whose-context-runs-the-work)). Pass that context
to downstream calls. Cancelling it is all Limitful can do; a function that
ignores it runs on, and keeps its slot until it returns.

| Who stops a running job | Its context | When `Do` returns | Outcome |
| --- | --- | --- | --- |
| The caller: cancelled, or its deadline passed | Cancelled at once | **At once** | `ErrCancelled` at `Executing`, caused by the context's error |
| The execution timeout | Cancelled, with cause `ErrTimedOut` | When the function returns | An error becomes `ErrTimedOut` at `Execution` with it as `Cause`; `nil` is a success and keeps its value |
| [Shutdown](#shutdown) | Cancelled, with cause `ErrClosed` | At once | `ErrCancelled` at `Executing`, caused by `ErrClosed` |

**A launched job's function is always called, exactly once**, even if its context
is already cancelled by then. A controller reports `Executing` and `Execution`
only for launched jobs. So with those two stages or a `*TaskError` your function
is called; with any other error it never is.

### After an error, leave captured variables alone

Because `Do` can return first, a function that is still running can still
write to what it captured. After an error, do not read or reuse those
variables: that is a data race. `Call` hands the value over safely, so prefer
it whenever the function produces something.

```go
package examples

import (
	"context"
	"database/sql"

	"github.com/MatanelGordon/Limitful/go"
)

func stock(ctx context.Context, c limitful.Controller, db *sql.DB, sku string) (int, error) {
	return limitful.Call(ctx, c, func(work context.Context) (int, error) {
		var n int // belongs to the function, not to the caller
		err := db.QueryRowContext(work, "SELECT units FROM stock WHERE sku = $1", sku).Scan(&n)
		return n, err
	})
}
```

A value that arrives after its caller has left is dropped and nobody closes
it. Read and close files, rows and response bodies inside the function.

### Wait for the function when it uses something you must give back

A response writer, a stream, a pooled buffer or a transaction belongs to the
caller and must not be in use after the caller returns. Let the function
close a channel, and wait for it when `Do` left early.

<!-- dx: helper joined -->
```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

// joined is Do for a function that uses something its caller must give back:
// it returns only when fn is no longer running.
func joined(ctx context.Context, c limitful.Controller, fn func(context.Context) error) error {
	finished := make(chan struct{})
	err := c.Do(ctx, func(work context.Context) error {
		defer close(finished)
		return fn(work)
	})
	if e, ok := err.(*limitful.Error); ok && e.Stage == limitful.Executing {
		<-finished // fn is called for certain, and Do did not wait for it
	}
	return err
}
```

The wait always ends if the function does: at `Executing` it is called, and its
context is already cancelled. With nested gates, join at every level: the outer
function returns as soon as the inner `Do` does.

### Finish work whose caller leaves

A payment must not stop halfway because a browser tab closed. Give `Do` a
context that does not carry the cancellation or the deadline. `Do` then waits
for the payment to end.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func settle(ctx context.Context, c limitful.Controller, pay func(context.Context) error) error {
	return c.Do(context.WithoutCancel(ctx), pay)
}
```

This also gives up removing the job while it is queued, so pair it with
`WithQueueWaitTimeout`, and with `WithExecutionTimeout` because the request no
longer bounds it.

## Shutdown

The owner calls `Close(mode ShutdownMode)`, which blocks until every function
has returned ([GO-008](decisions.md#go-008-how-does-shutdown-join)).

| | Queued jobs | Running jobs |
| --- | --- | --- |
| `Close(Drain)` | All run | Finish, however long they take |
| `Close(Drain)` with `WithGracefulShutdownPeriod(d)` | Run during `d`; then cancelled | Finish during `d`; then their contexts are cancelled |
| `Close(CancelPending)` | Cancelled at once | Their contexts are cancelled at once |
| `Close(CancelPending)` with the period | Cancelled at once | Finish during `d`; then their contexts are cancelled |

The period counts from the first `Close`. A later `Close(CancelPending)`
escalates a drain; a later `Close(Drain)` changes nothing. Every call waits
for the same shutdown, and `Done() <-chan struct{}` closes when it is over, so
waiting on `Done()` after `Close` is redundant. New calls fail with `ErrClosed`.

Limitful never listens for process signals. The application maps each signal to
a mode ([SIGTERM and Ctrl+C recipe](channels.md#shut-down-on-a-process-signal)).

`Close` waits for functions, not callers: one that ignores its context keeps
`Close` waiting after its caller has been told. Never call `Close` from a
function it waits for.

See [the shared contract](../../subsystems/controller-contract.md) and
[deterministic cancellation tests](testing.md).
