# Go v1 design decisions

These records decide how accepted, language-neutral behavior is **expressed**
in Go. They do not amend the [neutral decisions](../../decisions.md), and a newer
neutral record wins: the affected records below are marked superseded, with a
link to what replaced them.
Every option is shown as code in a realistic scenario. Each block is a
separate file that the [DX harness](_dx-harness/README.md) compiles; local
types in a rejected option model that alternative and are not exports. The
[guide](README.md) uses only the selected forms.

## Owner decisions

The first four questions were answered on 2026-12-22. Each record keeps its
question, its options and the round-2 devil's-advocate case as history. The
[later decisions](#later-owner-decisions) changed two of those answers.

| ID | Question | Owner's answer | Shared record |
| --- | --- | --- | --- |
| [GO-004](#go-004-how-are-settings-validated) | Portable default `max_queued`; defaults for retry attempts and delay, batch size and interval, the over-max policy; meaning of an unset execution timeout | `max_queued` defaults to 1024; a dynamic child has no default and takes its bound as a parameter ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)). The settings with no default become positional parameters, because a required parameter must be checked by the compiler. An unset execution timeout means none | [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child) |
| [GO-007](#go-007-whose-context-runs-the-work) | When does a caller who cancels a running job get its answer, and what context does the job get? | When the callback returns. The job's context drops the caller's cancellation but keeps the caller's deadline (Option C). **Superseded by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)**, below | [D-243](../../decisions.md#d-243-a-callers-deadline-bounds-running-work-where-the-language-keeps-it-separate-from-cancellation) |
| [GO-008](#go-008-how-does-shutdown-join) | May a drain escalate to cancel-pending? | Yes, in every binding, never the reverse (Option C). What happens to running jobs: see D-248 below | [D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse) |
| [GO-010](#go-010-how-do-events-reach-go-consumers) | May a channel subscription drop telemetry instead of blocking the job? | Yes: it drops when full and counts in `Dropped()`; `WithObserver` stays lossless (Option C) | [D-242](../../decisions.md#d-242-a-queued-event-subscription-may-drop-telemetry-and-counts-what-it-drops) |

### Later owner decisions

| Shared record | What it means for Go | Go record |
| --- | --- | --- |
| [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) | Work runs on its own goroutine with a context derived from the caller's; a caller who leaves hears `ErrCancelled` at once; `WithGracefulShutdownPeriod` | [GO-007](#go-007-whose-context-runs-the-work), [GO-008](#go-008-how-does-shutdown-join), [GO-009](#go-009-which-runtime-and-language-floor) |
| [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay), [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure) | `WithAttempts` (3) and `WithDelay` (100 ms) or `WithBackoff` are options; a fixed rule says what is retried | [GO-004](#go-004-how-are-settings-validated), [GO-006](#go-006-where-does-retry-sit) |
| [D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls), [D-251](../../decisions.md#d-251-the-coalescing-key-option-is-named-sharejobby), [D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation) | `WithShareJobBy` on `Wrap` and `WrapDo`, event `CallCoalesced` | [controller](controller.md#share-one-job-between-identical-calls) |
| [D-255](../../decisions.md#d-255-go-static-groups-are-built-with-newgroup), [D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn) | `NewGroup(name, concurrency, match, ...)`; `MaxQueued(n)` as a labelled bound | [GO-004](#go-004-how-are-settings-validated) |
| [D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding) | A retry inside a controller is accepted without a warning | [GO-006](#go-006-where-does-retry-sit) |
| [D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings) | `AdaptiveCapacityPolicy` is an interface with `Propose` and `Check`; the controller's number is the ceiling; `Warnings()`; no `WithOverclock` | [adaptive policy](adaptive-capacity-policy.md) |

## Index

| ID | Question | Pick |
| --- | --- | --- |
| [GO-001](#go-001-how-do-i-run-a-job) | Primary entry point | `Do` with a callback; `Call[T]` for values; `Wrap` for reuse |
| [GO-002](#go-002-who-owns-the-budget) | One controller or operation plus limiter | One controller per budget, borrowed by every operation |
| [GO-003](#go-003-what-is-application-input) | Input shape | Closures capture arguments; `Wrap` and routing use a generic `I` |
| [GO-004](#go-004-how-are-settings-validated) | Construction | Required values positional; typed `With*` options all have defaults, retry included; `max_queued` defaults to 1024; `NewGroup` and `MaxQueued(n)` for groups |
| [GO-005](#go-005-what-crosses-the-error-boundary) | Errors | `*Error` with sentinel `Kind` and `Stage`, `*TaskError`, `*RetryExhaustedError` |
| [GO-006](#go-006-where-does-retry-sit) | Retry | Generic `Retry`, normally outside the gate, accepted inside; separate `DeferredRetryQueue` |
| [GO-007](#go-007-whose-context-runs-the-work) | Cancellation | Work context derives from the caller's; a caller who leaves hears it at once (changed by D-248) |
| [GO-008](#go-008-how-does-shutdown-join) | Shutdown | Blocking, idempotent `Close(mode)` plus `Done()`; a later `CancelPending` escalates a drain; `WithGracefulShutdownPeriod` (D-248) |
| [GO-009](#go-009-which-runtime-and-language-floor) | Runtime and floor | Go 1.26; the work runs on a goroutine of its own (changed by D-248) |
| [GO-010](#go-010-how-do-events-reach-go-consumers) | Events | `Subscribe` channel drops when full and counts in `Dropped()`; `WithObserver` callback never drops (owner decision) |
| [GO-011](#go-011-does-go-need-parallelworkers) | ParallelWorkers | Keep, as a blocking `Run(ctx)` |
| [GO-012](#go-012-how-should-batching-reply) | Accumulator reply | Blocking `Submit`, plus non-blocking `Enqueue` receipts (changed in round 2) |
| [GO-013](#go-013-is-weighted-batching-just-an-option) | Weighted batching | Distinct constructor; `OverMaxReject`, `OverMaxRunAlone` |
| [GO-014](#go-014-should-probe-stream-readings) | Probe | Retained value with `Current`, `Snapshot` and a latest-wins `Changed()` |
| [GO-015](#go-015-what-should-carry-many-results) | Fan-out | Exported `limitful.Map` over `iter.Seq` (changed in round 2), plus native recipes |
| [GO-016](#go-016-which-integrations-live-in-core) | Packaging | Standard-library core; Redis, gRPC, OTel, Prometheus as modules |
| [GO-017](#go-017-can-synctest-replace-clock) | Time and tests | Public `Clock`, `limitfultest.ManualClock`, and `synctest` |
| [GO-018](#go-018-how-much-of-effect-translates) | Effect-TS | Translate the discipline, not the effect type |
| [GO-019](#go-019-how-is-an-operation-named) | Operation name | A `Named(c, name)` view; `Event.TaskName` |
| [GO-020](#go-020-how-is-a-dynamic-groups-policy-given) | Dynamic group policy | A `GroupConfig` value for every key; `NewDynamicGroupControllerFunc` for a policy per key |

## GO-001 How do I run a job?

**Status:** Proposed · **Affects:** [controller](controller.md), [integrations](integrations.md), every controller page

### Context

A checkout handler saves a cart under the same database limit as every other
request. Should the handler hand the controller a function to run, acquire
a permit and release it, bind the function once at startup, or send the work
over a channel? The answer decides who releases capacity when the database
returns an error, and whether the controller can see that error at all.

### Options

#### Option A — block in Do

The handler passes the function it already has. `Do` waits for admission,
runs it and returns its error. (Since [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) it runs on a goroutine of its own.)

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func syncCart(ctx context.Context, c limitful.Controller, save func(context.Context) error) error {
	return c.Do(ctx, save)
}
```

- **Pro:** `func(context.Context) error` is already the shape of most Go I/O
  functions, so nothing is adapted.
- **Pro:** the callback returning is an unambiguous release point, on
  success, error and panic alike.
- **Con:** every call site must remember to go through the gate; a direct
  call to `save` bypasses it silently.

#### Option B — wrap once

Startup code binds the function to the controller and injects the result,
which has the original signature.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func catalog(c limitful.Controller, load func(context.Context, string) (int, error)) func(context.Context, string) (int, error) {
	return limitful.Wrap(c, load)
}
```

- **Pro:** the catalog service receives a plain
  `func(context.Context, string) (int, error)` and never imports Limitful.
- **Pro:** every caller of that function spends the same budget, so nobody
  can forget the gate.
- **Con:** a one-off operation needs an extra binding step, and the bound
  function fixes one input type.

#### Option C — permits

The controller exposes `Acquire` and `Release`, like `semaphore.Weighted`.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type permits interface {
	limitful.Controller
	Acquire(context.Context) error
	Release()
}

func publish(ctx context.Context, p permits, send func() error) error {
	if err := p.Acquire(ctx); err != nil {
		return err
	}
	defer p.Release()
	return send()
}
```

- **Pro:** a permit can span work that is not one function call, such as an
  open stream.
- **Con:** a missing `Release` on one error path permanently shrinks the
  pool, and nothing detects it.
- **Con:** the controller never sees the task's error or completion, so it
  cannot report `*TaskError`, emit `ItemComplete` or signal an execution
  timeout.

#### Option D — send work

Producers send a work item and a reply channel to a controller-owned queue.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type write struct {
	run   func() error
	reply chan error
}

type sink interface {
	limitful.Controller
	Writes() chan<- write
}

func enqueue(ctx context.Context, c sink, save func() error) error {
	reply := make(chan error, 1)
	select {
	case c.Writes() <- write{save, reply}:
		return <-reply
	case <-ctx.Done():
		return ctx.Err()
	}
}
```

- **Pro:** a producer can `select` between submission and its own shutdown.
- **Con:** every submission needs a second channel to get its result.
- **Con:** once sent, a particular buffered request cannot be cancelled and
  removed, which INV-7 requires.

### Comparison

| Criterion | A `Do` | B `Wrap` | C permits | D channel |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | One call with the existing function | Bind once, then call as before | Acquire, check error, defer release | Build a message and reply channel |
| Advanced power | `DoWith` metadata, `Call[T]` values | Dedup key, typed input | Spans non-call work | Producer `select` |
| Type-system friction | None | Generic, inferred | None | Reply types per job |
| Ecosystem fit | `errgroup`, middleware | Dependency injection | `x/sync/semaphore` | Pipelines |
| Testability | Call it | Call the result | Must test release paths | Must drain replies |
| Invariant safety | Release and error observed | Same as A | Leaks possible; no task error | Cancelled items stay queued |

### Decision

`Do(ctx, fn)` is the primary entry point. `Call[T](ctx, c, fn)` returns a
value without a dummy result; `Wrap` and `WrapDo` bind a function for reuse.
`JobController` adds `DoWith` and `CallWith` for per-job `JobOptions`.
Middleware and adapters are built on these, never the reverse.

### Why

The controller needs to know two moments for every job: when it may start
and when it has finished. A callback gives it both. Limitful calls the
function after admission and regains control when it returns, so the slot is
released on success, error and panic alike, the error is classified as a
task failure, and the execution context can be cancelled when the execution
timeout fires.

A permit gives the start but trusts the caller for the finish: one missing
`Release` shrinks the pool forever, and the controller never sees the
failure it is supposed to report. A work channel moves the job to another
goroutine, which needs a reply channel per job and makes it impossible to
remove one cancelled request from the buffer.

`Wrap` is kept beside `Do` because the most common integration is "give this
service a function with the same signature", which lets the service stay
ignorant of Limitful. The same callback shape works for throughput gates,
which spend credits at launch instead of holding a slot, so callers never
need to know which kind of gate they were given.

### Consequences

- No raw permit or channel queue. [Channels](channels.md) carry results and
  input in front of the gate instead.
- A long-lived stream (a WebSocket session, a gRPC stream) holds its slot by
  running the whole session inside `Do`.
- Operations are named with a [`Named`](#go-019-how-is-an-operation-named)
  view, not by a separate controller.
- Round-2 devil's advocate: a permit with `Release(err error)` would also let
  the controller see the outcome, and Go developers write
  `defer sem.Release(1)` daily. The pick holds because `Do` needs no caller
  discipline at all, but a lease is not ruled out (below).

### What would change this decision

- A required long-lived lease with a defined release, abandonment and
  timeout contract in the neutral spec. It would arrive as an adapter,
  `Acquire(ctx, JobOptions) (*Slot, error)` with `Slot.Release(err error)`, so
  the controller still observes each outcome; `Do` stays primary.

## GO-002 Who owns the budget?

**Status:** Proposed · **Affects:** all controllers

### Context

Reads and writes compete for the same database connections. A developer who
adds a second operation should not accidentally double the connection
budget. C# separates operations from a shared limiter
([D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters));
TypeScript shares one controller resource
([D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers)).

### Options

#### Option A — one controller

Each budget is one controller. Every operation that spends it borrows the
same pointer.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func refresh(ctx context.Context, c limitful.Controller, read, write func(context.Context) error) error {
	if err := c.Do(ctx, read); err != nil {
		return err
	}
	return c.Do(ctx, write)
}
```

- **Pro:** the read and the write provably debit one budget.
- **Pro:** adding an operation adds no resource and no lifetime.
- **Con:** the application must inject or capture the same pointer
  everywhere; two `New` calls make two budgets.

#### Option B — operation object

Each operation is a typed object that owns, or points to, a limiter.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type operation[T any] interface {
	Run(context.Context, T) error
	Limiter() limitful.Controller
}

func archive(ctx context.Context, store operation[string]) error {
	return store.Run(ctx, "invoice-42")
}
```

- **Pro:** a typed operation is easy to inject, and the archive service
  cannot send it the wrong input type.
- **Con:** sharing a budget needs a second object behind the operations, and
  it is unclear which one closes the shared queue.
- **Con:** each operation is a new type to name and document.

### Comparison

| Criterion | A one controller | B operation object |
| --- | --- | --- |
| Simple-path ergonomics | One `New`, many `Do` | One type per operation |
| Advanced power | Heterogeneous jobs share snapshot and events | Per-operation typing |
| Type-system friction | One small interface | Generic interface per input |
| Ecosystem fit | Like `*sql.DB` shared by all queries | Repository pattern |
| Testability | Fake `Controller` in one place | Fake per operation |
| Invariant safety | One ceiling, one shutdown | Accidental second budget; ambiguous close |

### Decision

Create one controller per shared budget and pass that pointer to every
operation that spends it. Wrapped functions and routing views (`For`) borrow
the controller; they never create or close their own allocation.

### Why

A budget is shared, stateful and owned: a queue, in-flight counters, timers,
subscribers and a shutdown. An operation is stateless: a function and its
argument type, and in Go a function value already carries both
(`func(context.Context, string) (int, error)`). If each operation owned a
limiter, adding a write beside a read would quietly create a second budget
unless someone remembered to share one, and nobody would be sure which
object closes the queue.

Making the controller the only owned resource gives each budget one pointer
to inject, one `defer c.Close(limitful.Drain)`, one snapshot and one event
stream, however many operations spend it. This is the `*sql.DB` model Go
developers already use. It matches TypeScript's D-237; C# separated the
roles to get typed results per operation on one class, which Go gets from
generic functions instead.

### Consequences

- One queue domain, event source, snapshot and shutdown across
  heterogeneous jobs.
- Mocking the budget in tests means faking the one-method `Controller`
  interface.
- Operations still have an identity: a [`Named`](#go-019-how-is-an-operation-named)
  view labels a shared budget's events per operation (`Event.TaskName`)
  without becoming a second budget. This answers the round-2 point that C#'s
  split buys a per-operation name.

### What would change this decision

- Operations acquiring independent lifetimes or policy state, such as a
  per-operation queue that must close separately.

## GO-003 What is application input?

**Status:** Proposed · **Affects:** controller, grouping

### Context

The payment function already accepts an order ID and an amount in cents.
Should callers rewrite it to accept a single request object? D-211 (C#) and
D-217 (TypeScript) require one object input in those bindings; they do not
bind Go. D-111 keeps scheduling metadata (`JobOptions`) out of business
arguments in every binding.

### Options

#### Option A — capture positional arguments

The callback closes over the arguments it needs.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func bill(ctx context.Context, c limitful.Controller, pay func(context.Context, string, int) error) error {
	return c.Do(ctx, func(work context.Context) error { return pay(work, "order-8", 1200) })
}
```

- **Pro:** the existing `pay(ctx, order, cents)` signature survives unchanged.
- **Pro:** the compiler checks every argument at the call site.
- **Con:** a queued closure sees later mutations of captured slices or maps.

#### Option B — require one record

Every controlled function takes exactly one request struct.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Payment struct {
	Order string
	Cents int
}

func bill(ctx context.Context, c limitful.Controller, pay func(context.Context, Payment) (string, error)) (string, error) {
	return limitful.Wrap(c, pay)(ctx, Payment{Order: "order-8", Cents: 1200})
}
```

- **Pro:** named fields make units visible (`Cents`, not a bare `int`).
- **Pro:** a routing selector can inspect the request before submission.
- **Con:** even a scalar lookup by SKU needs a struct and an adapter.

#### Option C — parameterize the input

`Wrap` is generic over one input type, inferred from the function.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func lookup(ctx context.Context, c limitful.Controller, price func(context.Context, string) (int, error)) (int, error) {
	return limitful.Wrap(c, price)(ctx, "book-7")
}
```

- **Pro:** Go infers the input and result types; scalars and structs both work.
- **Pro:** routing can evaluate a selector over the same typed input.
- **Con:** functions with several business arguments still need a closure
  or a struct.

### Comparison

| Criterion | A capture | B record | C generic input |
| --- | --- | --- | --- |
| Simple-path ergonomics | No new type | New struct per operation | Inferred |
| Advanced power | Any arity | Field-level routing | Routing over `I` |
| Type-system friction | None | Adapters for scalars | One type parameter |
| Ecosystem fit | `errgroup`, `http.HandlerFunc` style | Request structs in RPC | Generic helpers |
| Testability | Direct call | Construct the record | Direct call |
| Invariant safety | Mutation risk on captures | Copy semantics visible | Same as A for pointers |

### Decision

`Do` and `Call` take a closure that captures its arguments. `Wrap`, `WrapDo`
and group routing (`For`) take one generic input `I`. Copy mutable input
before submitting it. Keep `ctx` as the first parameter and out of `JobOptions`.

### Why

Go functions take positional arguments, and the payment function already
has the signature it needs. A closure passed to `Do` captures those
arguments with full compile-time checking and no new type, so the
single-object input that TypeScript and C# require would only add ceremony.
The scheduler never looks at the arguments to count a slot.

Two features do need to see the input. `Wrap` must return a function with
the same signature, and group routing must evaluate a predicate or a key
selector over it. Those take one generic type `I`, inferred from the
function, so a SKU string works as well as a struct. The cost of capture is
that a queued closure observes later changes to captured slices or maps;
the docs say to copy them first.

### Consequences

- No reflection, forced records or metadata hidden in context values.
- A captured variable that the function writes is not safe to read after an
  error, because the function may still be running
  ([GO-007](#go-007-whose-context-runs-the-work)). `Call` returns values safely.

### What would change this decision

- A neutral requirement that the library introspect every job's arguments,
  for example for automatic deduplication.

## GO-004 How are settings validated?

**Status:** Accepted — owner decision 2026-12-22 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child), [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)); revised from Option A to defaults plus positional parameters. Superseded in part: retry attempts and delay by [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay), `Group` literals by [D-255](../../decisions.md#d-255-go-static-groups-are-built-with-newgroup), a dynamic child's bare `int` bound by [D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn) · **Affects:** every constructor, `JobOptions`

> **Owner decision (answered 2026-12-22; kept as history).** *Question:* what are the portable defaults for
> `max_queued`, accumulator batch size and accumulation interval, the
> weighted over-max policy, retry attempts and delay, and the execution
> timeout? *Options:* keep them required with no default; choose portable
> values; choose per-utility values. *Recommendation:* keep them required
> for v1 and read an unset execution timeout as "none"; adding a default
> later breaks no Go call site. *Would supersede:* new; it closes the
> corresponding open items in the neutral specs.
>
> *The other side (round-2 devil's advocate):* "required option" is an
> oxymoron to a Go reviewer, since `With*` means optional and zero-config
> constructors are the norm (`http.Client{}`, `grpc.NewClient(target)`); the
> rule needs a bespoke harness check because the type system cannot say it;
> and a number the newcomer cannot size is not safer than a documented
> finite default. The reviewer recommends a portable `max_queued` default
> (the 1024 draft candidate) and keeping attempts, delay, batch size and
> over-max required. Option E below is the reviewer's construction shape.

### Context

A report service sets one limit today and tunes queuing tomorrow, often from
a configuration file. Configuration must reject bad values with an
actionable error at startup, and must distinguish an absent job cost (one
credit) from an explicit zero (invalid), even on a rate gate where **any**
explicit cost fails ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)).

Several settings have no portable default yet: the spec marks `max_queued`,
accumulator batch size and interval, the over-max policy, retry attempts and
delay, and the execution timeout `Undecided`. Every queue must be finite
(INV-3), so Go cannot silently pick a bound, and must not invent a number
the other bindings would not share. The question is how a Go caller states
such a value: as a positional argument, or as an option that the
constructor requires.

### Options

#### Option A — typed functional options; Undecided settings are required options

Only the defining values are positional. Everything else is a typed `With*`
option, and an option whose default is `Undecided` is required: `New`
returns `ErrInvalidConfig` naming it when it is absent.

```go
package examples

import (
	"errors"
	"fmt"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type ReportSettings struct {
	Concurrency int
	Backlog     int
	MaxWait     time.Duration
}

func reportGate(s ReportSettings) (*limitful.RateController, error) {
	c, err := limitful.NewRateController(s.Concurrency,
		limitful.WithMaxQueued(s.Backlog),
		limitful.WithQueueWaitTimeout(s.MaxWait))
	if errors.Is(err, limitful.ErrInvalidConfig) {
		return nil, fmt.Errorf("report gate: check reports.backlog and reports.concurrency: %w", err)
	}
	return c, err
}
```

- **Pro:** the call reads as labeled settings; `WithMaxQueued(s.Backlog)`
  cannot be confused with the concurrency.
- **Pro:** when the owner picks a default, the requirement disappears and
  every existing call keeps compiling and behaving the same.
- **Pro:** per-utility option interfaces reject a misplaced option at
  compile time (`WithOverMax` on a rate gate does not compile).
- **Con:** forgetting a required option is a startup error, not a compile
  error. The [harness](_dx-harness/README.md) checks every example for it.

#### Option B — config values

One exported struct per utility, validated by `New`.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

type config struct {
	Concurrency int
	MaxQueued   *int
}

func reports(build func(config) (*limitful.RateController, error)) (*limitful.RateController, error) {
	return build(config{Concurrency: 4, MaxQueued: new(20)})
}
```

- **Pro:** editors list every field at the construction site, and the
  struct can be decoded from a configuration file.
- **Con:** optional numbers need pointers or presence markers whenever zero
  means something, and adding a field to an exported struct is easy to get
  wrong for callers using positional literals.
- **Con:** a required field still fails only at `New`, like Option A.

#### Option C — builder

A chained builder ending in `Build()`.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

type builder interface {
	MaxQueued(int) builder
	Build() (*limitful.RateController, error)
}

func reports(b builder) (*limitful.RateController, error) {
	return b.MaxQueued(20).Build()
}
```

- **Pro:** chaining makes the available settings visible, and a phased
  builder could make a missing bound a compile error.
- **Con:** callers must remember the final `Build`, must not share a builder
  across goroutines, and phase types multiply exported names. Builders are
  rare in Go APIs.

#### Option D — Undecided settings as positional arguments

The queue bound joins the concurrency as a required parameter.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

// newRateController models a constructor taking the bound positionally.
type newRateController func(concurrency, maxQueued int, options ...limitful.RateOption) (*limitful.RateController, error)

func reports(newRate newRateController) (*limitful.RateController, error) {
	return newRate(4, 20) // newRate(20, 4) also compiles
}
```

- **Pro:** a missing bound is a compile error, as with `make(chan T, n)`.
- **Con:** two adjacent unlabeled integers swap silently; Go has no named
  arguments, and the same mistake with `rate.NewLimiter(r, b)` is common.
- **Con:** when a default is chosen, the parameter either stays forever or
  its removal breaks every caller. Accumulators would grow to four or five
  positional values.

#### Option E — a limits struct for the defining values

Raised by the round-2 devil's advocate: the defining values and the bound
travel together in a small named struct, and everything else stays an option.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

// RateLimits models the defining values of a rate gate as one struct.
type RateLimits struct {
	Concurrency int
	MaxQueued   int // zero would mean "the portable default" once one exists
}

type newRateFromLimits func(limits RateLimits, options ...limitful.RateOption) (*limitful.RateController, error)

func reports(newRate newRateFromLimits) (*limitful.RateController, error) {
	return newRate(RateLimits{Concurrency: 4, MaxQueued: 20})
}
```

- **Pro:** named fields at the call site, so nothing can be swapped, and a
  missing bound is visible as `MaxQueued: 0` in review.
- **Pro:** when the owner picks a default, the zero value becomes it with no
  API change, and the struct decodes from a configuration file.
- **Con:** the one-number simple path becomes a struct literal, and every
  utility needs its own limits type (`ThroughputLimits`, `BatchLimits`, …).
- **Con:** until a default exists, `MaxQueued: 0` still fails only at `New`,
  exactly like Option A, so it does not remove the startup error.

### Comparison

| Criterion | A options, required while Undecided | B config struct | C builder | D positional | E limits struct |
| --- | --- | --- | --- | --- | --- |
| Simple-path ergonomics | Defining value plus labeled bound | Struct literal | Chain and `Build` | Shortest, unlabeled | Struct literal per utility |
| Advanced power | Functions, policies, seams as options | Data only, functions awkward | Same as A | Positional only | Same as A |
| Type-system friction | Sealed option interfaces per utility | Pointer fields for presence | Phase types | None | One limits type per utility |
| Ecosystem fit | Uber guide, gRPC dial options | `http.Server`, `tls.Config` | Uncommon in Go | `make`, `rate.NewLimiter` | `redis.Options`-style |
| Testability | Same | Same | Same | Same | Same |
| Invariant safety | Missing bound fails at startup; swaps impossible | Missing bound fails at startup | Compile-time possible | Compile-time, but swappable | Missing bound fails at startup; visible zero |
| Evolution when a default is chosen | No change | No change | No change | Breaking | No change |

### Decision

The owner's rule: **a required setting must be checked by the compiler.** In
Go only a positional parameter is, so every setting is either positional or
has a default ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)).

- `New*` takes the defining values positionally (`concurrency`; `limit, per,
  strategy`; the work function and `maxWorkers`), then typed variadic options
  that all have defaults, and returns `(*T, error)` before starting anything.
- Settings with no portable default are positional too (Option D for these
  only), each next to a value of a different type so they cannot be swapped:
  - `NewAsyncAccumulator(batch, maxBatchSize int, interval time.Duration, ...)`.
  - `NewWeightedAsyncAccumulator(batch, maxBatchWeight, weight, interval time.Duration, overMax OverMaxPolicy, ...)`.
  - The `...With` variants take the same values before their hooks.
- Retry has defaults, so its settings are options ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)):
  `Retry(ctx, fn, ...)` makes three attempts 100 ms apart. `WithAttempts`,
  and `WithDelay` or `WithBackoff`, change that; both waits together are refused.
- `WithMaxQueued` is optional: 1024 by default.
- A static group is `NewGroup(name, concurrency, match, ...GroupOption)`
  ([D-255](../../decisions.md#d-255-go-static-groups-are-built-with-newgroup)), so leaving one of the three out does not compile. `MaxQueued(n)`
  is its optional bound, 1024 by default.
- A dynamic group's child has no default bound ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)). `ConcurrencyGroup(limit,
  MaxQueued(n), ...)` and `ThroughputGroup(limit, per, strategy, MaxQueued(n), ...)`
  take it as a labelled value ([D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn)).
- An unset execution timeout means none.

An invalid value (a negative bound, a nil function) still returns an error
matching `ErrInvalidConfig` and naming the setting. `JobOptions` is a plain
struct copied once at submission, with `Cost *int` so nil means one credit.

### Why

Option A's "required option" fails when the program starts, not when it
compiles; only a docs checker enforced it, and users never get that checker.
The owner ruled that out.

Option D's objection was two adjacent integers that swap silently. That is
why `max_queued` gets a default instead of a parameter: `NewRateController(8,
100)` would have been exactly that trap. The other positional settings sit
beside a value of another type (`int` and `time.Duration`, `time.Duration` and
`OverMaxPolicy`), so a swap does not compile. Group bounds are the one place where two numbers would sit side by
side, so there the bound is a `MaxQueued(n)` struct: it does not compile when
swapped, bare or missing. Option D's other objection, that a later default leaves the
parameter in place, is accepted: these settings have no default because the
right value depends on the caller's workload.

`JobOptions` is different from constructor configuration because it is
small, per call and inspected on every submission. `Cost` stays `*int`
although the round-2 review (S8) asked for `Cost int` with zero meaning one
credit, the usual Go zero-value idiom. The shared contract requires an
explicit zero cost to **fail** at submission (controller-contract rule 2,
with identical numeric rules in every binding, INV-13), and the realistic
way to write one is a computed cost that rounds down: `Cost: rows / 100` on
a small export would silently spend one credit instead of failing. With
`*int`, nil is absent and `new(rows / 100)` that yields zero is rejected,
the same as in Rust and Python; Go 1.26's `new(expr)` keeps it one token.

### Consequences

- Forgetting a required setting does not compile. The DX harness's
  required-settings check is gone, because the type check now does its job.
- A `WithMaxQueued` among a dynamic child's options is rejected as a
  contradiction of its `MaxQueued(n)`.
- Repeated values of the same option use the last setting, so a service can
  append overrides to a shared slice. A shared retry policy is such a slice
  ([retry-decorator.md](retry-decorator.md#share-one-policy-across-a-service)).
- Each owner names its own option interface (`RateOption`,
  `AccumulatorOption`, …), so a misplaced option does not compile.
  `WithMaxBatchSize` remains as an optional count bound on the weighted
  accumulator only.
- Both grouping owners use `WithGlobalConcurrency`, following TypeScript; the
  neutral dynamic draft calls the same bound `globalCeiling`.
  `ConcurrencyGroup` and `ThroughputGroup` create opaque configs with absent
  and present `per` respectively (ADR-0012), so only throughput accepts
  strategy arguments.
- Superseded forms, for readers of older notes: `Retry(ctx, fn, attempts,
  backoff, ...)` with `FixedBackoff(d)` (until [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)), the
  `Group{Name, Concurrency, MaxQueued, Match, Options}` literal (until [D-255](../../decisions.md#d-255-go-static-groups-are-built-with-newgroup))
  and `ConcurrencyGroup(limit, maxQueued int, ...)` (until [D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn)).

### What would change this decision

- A portable default for a positional setting. The parameter would stay, so
  such a default would be documented as the value to pass.
- Most callers needing to deserialize complete resource configurations, which
  would favor publishing config structs beside the options.

## GO-005 What crosses the error boundary?

**Status:** Proposed · **Affects:** controller, retry, workers

### Context

A payment can fail because the queue filled or because the payment service
declined it. The caller must tell these apart even after wrapping
([D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)),
must see the stage of a timeout or cancellation, and after retries must be
able to inspect **every** failed attempt, not only the last
([D-017](../../decisions.md#d-017-exhausted-retries-surface-an-aggregated-error)).

### Options

#### Option A — sentinels alone

Each category is an exported `error` value matched with `errors.Is`.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func busy(err error) bool {
	return errors.Is(err, limitful.ErrQueueFull)
}
```

- **Pro:** `errors.Is` works through any `%w` wrapping, and a handler maps
  queue pressure to HTTP 503 in one line.
- **Con:** a sentinel carries no stage, job ID or cause, so "timed out
  while queued" and "timed out while running" look the same.

#### Option B — separate concrete types

One exported struct per category, matched with `errors.AsType`.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

type timeoutError struct {
	Stage string
	Job   limitful.JobOptions
}

func (e *timeoutError) Error() string {
	return "expired: " + e.Stage
}

func waiting(err error) bool {
	e, ok := errors.AsType[*timeoutError](err)
	return ok && e.Stage == "queue-wait"
}
```

- **Pro:** category-specific fields are easy to discover.
- **Con:** about ten exported types, each needing its own branch to read the
  shared fields (stage, job ID).
- **Con:** "is this any Limitful refusal?" needs a list of every type.

#### Option C — tagged wrapper and error tree

One `*Error` type whose `Kind` is a sentinel and whose `Stage` is shared,
plus `*TaskError` for the callback's own failure and a multi-error for
exhausted retries.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func admission(err error) bool {
	e, ok := err.(*limitful.Error)
	return ok && errors.Is(e, limitful.ErrTimedOut) && e.Stage == limitful.QueueWait
}

func attempts(err error) int {
	if e, ok := errors.AsType[*limitful.RetryExhaustedError](err); ok {
		return len(e.Unwrap())
	}
	return 0
}
```

- **Pro:** a type switch separates "the gate refused" (`*Error`) from "your
  function failed" (`*TaskError`); `errors.Is` matches the category.
- **Pro:** `Unwrap() []error` keeps every attempt reachable with the
  standard `errors` package.
- **Con:** a `*limitful.Error` nested inside a task failure belongs to an
  inner gate, so classify the direct result before wrapping it.

### Comparison

| Criterion | A sentinels | B concrete types | C wrapper and tree |
| --- | --- | --- | --- |
| Simple-path ergonomics | `errors.Is` only | `errors.AsType` per type | `errors.Is`, one type switch |
| Advanced power | No details | Per-type fields | Stage, job ID, cause, every attempt |
| Type-system friction | None | Many exports | Two types plus sentinels |
| Ecosystem fit | `io.EOF`, `sql.ErrNoRows` | `*fs.PathError` | `*url.Error`, `errors.Join` |
| Testability | Compare sentinel | Assert type | Both |
| Invariant safety | Task and controller failures can blur | Separate | Separate by type (D-185) |

### Decision

Return `(T, error)` or `error`. A controller failure is `*limitful.Error`
with `Kind` (a sentinel such as `ErrQueueFull`), `Stage`, `JobID` and
`Cause`. A callback failure is `*limitful.TaskError` wrapping the cause.
Exhausted retries return `*limitful.RetryExhaustedError`, which matches
`ErrRetryExhausted`, exposes `Unwrap() []error` over every attempt and
`Last()`. A panic in a user callback is recovered as `*PanicError`, with the
value and stack, inside the task failure; observer panics are isolated
separately.

### Why

Go callers already know two tools: `errors.Is` asks "is this that kind of
failure?" and `errors.As` (or `errors.AsType`) asks "give me the details".
The hybrid uses both. Every refusal is one `*Error` type, so
`errors.Is(err, limitful.ErrQueueFull)` works through any wrapping while a
switch on `*limitful.Error` versus `*limitful.TaskError` tells the gate's
refusal apart from the function's own failure. Sentinels alone cannot say
where a timeout happened; a type per category multiplies exports and makes
the shared fields awkward to reach.

Retries must not hide earlier failures. `*RetryExhaustedError` implements
`Unwrap() []error`, the Go 1.20 multi-error convention, so
`errors.Is(err, ErrCardDeclined)` searches every attempt and
`errors.Is(err, limitful.ErrRetryExhausted)` answers "did we run out?",
with no result library. The name matches TypeScript's and Python's
`RetryExhaustedError` and Rust's `Error::RetryExhausted`; round 1 called it
`RetryError`. Recovering panics at the callback boundary keeps one bad job
from crashing a server goroutine that is serving other callers (INV-12),
while the stack stays available for diagnosis.

### Consequences

- No panic for expected failures; configuration errors are returned by `New`.
- `errors.Is(err, cause)` on a retry result means **any** attempt matched.
  Use `Last()` for the final one.
- `ErrClosed` is its own rejection category and does not match
  `ErrCancelled`; a job that shutdown stopped is `ErrCancelled` with
  `ErrClosed` as its cause (round 2, B1).
- Round-2 devil's advocate: no standard Go callback API wraps the error you
  return, so `err.(*MyErr)` stops working. The pick holds, because the
  naming contract fixes `*TaskError` for Go, `errors.As` and `errors.Is` see
  through it, and nested gates (an inner refusal returned by an outer
  callback) are only distinguishable because of the wrapper. The pages say:
  use `errors.As`, never a direct assertion, on a Limitful result.

### What would change this decision

- A binding-wide requirement for an exhaustive, compiler-checked error set,
  which Go cannot express without sum types.

## GO-006 Where does retry sit?

**Status:** Proposed; refined by [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay), [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure) and [D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding) · **Affects:** [retry](retry-decorator.md), composition

### Context

A price lookup should release its database slot while it waits to try
again (INV-6). A notification sender might instead want to return to its
HTTP caller at once and let failed sends retry later. These two callers need
different reporting paths ([D-014](../../decisions.md#d-014-two-retry-api-styles-awaited-and-deferred)),
and each retry must go through admission again
([D-015](../../decisions.md#d-015-awaited-retries-re-enter-normal-admission)).

### Options

#### Option A — nested calls

A generic `Retry` function calls a closure that enters the gate.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func price(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error)) (int, error) {
	return limitful.Retry(ctx, func(attempt context.Context) (int, error) {
		return limitful.Call(attempt, c, read)
	}, limitful.WithDelay(200*time.Millisecond))
}
```

- **Pro:** the order is visible: `Call` returns, releasing its slot, before
  `Retry` waits.
- **Pro:** the result type follows the price function; no adapter.
- **Con:** each extra policy adds a level of nesting.

#### Option B — policy list

Policies are middleware values applied from a slice.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type policy func(func(context.Context) error) func(context.Context) error

func refresh(ctx context.Context, c limitful.Controller, retry policy, load func(context.Context) error) error {
	gate := func(next func(context.Context) error) func(context.Context) error {
		return func(ctx context.Context) error { return c.Do(ctx, next) }
	}
	layers := []policy{retry, gate}
	for i := len(layers) - 1; i >= 0; i-- {
		load = layers[i](load)
	}
	return load(ctx)
}
```

- **Pro:** one list can be reused across endpoints, and reordering is a
  local edit.
- **Con:** a reader must know the iteration direction to see which policy
  holds the slot during backoff.
- **Con:** Go has no standard middleware type for functions returning an
  arbitrary `T`, so value-returning work needs a list per result type or
  captured results.

#### Option C — queue handoff

The caller submits to a `DeferredRetryQueue` and returns.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func notify(ctx context.Context, q *limitful.DeferredRetryQueue, send func(context.Context) error) error {
	return q.Submit(ctx, send)
}
```

- **Pro:** the HTTP request finishes before a delayed attempt runs.
- **Pro:** a shared queue bounds outstanding notifications.
- **Con:** the original caller gets an acceptance receipt, never the final
  outcome; that arrives as a terminal event.

### Comparison

| Criterion | A nested `Retry` | B policy list | C deferred queue |
| --- | --- | --- | --- |
| Simple-path ergonomics | One wrapper call | Build a list | Submit and return |
| Advanced power | Predicate, backoff, hooks | Reusable stacks | Bounded delayed backlog |
| Type-system friction | Generic `T` inferred | Per-result-type plumbing | Error-only work |
| Ecosystem fit | `cenkalti/backoff` v5 `Retry[T]` | Middleware chains | Job queues |
| Testability | Fake time, one return | Test the composed order | Observe terminal event |
| Invariant safety | Slot free during backoff by construction | Depends on order | Each attempt readmitted |

### Decision

Use generic `Retry` (or error-only `RetryDo`) **outside** the gate. Offer
`DeferredRetryQueue` as a separate owned resource with a required terminal
observer; its submission context bounds acceptance only. No policy list and
no hidden retry inside a controller (D-004). A caller may still put a retrying
function inside a controller: that is accepted without a warning, and the
[retry page](retry-decorator.md#both-orders) says what it costs ([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)).

### Why

A retry that waits while holding a slot wastes the capacity it is waiting
for: with eight slots and eight failing calls backing off, nothing else can
run. Writing `Retry` outside `Call` makes the safe order the obvious one.
`Call` returns, and releases its slot, before `Retry` sleeps, and the next
attempt goes through admission again, so the hard ceiling, the queue bound
and group routing apply to every attempt.

A policy list hides that order behind an iteration direction, and without a
standard Go middleware type for value-returning functions it would need its
own generic plumbing. Plain generic functions already compose:
`Retry(ctx, func(a) { return Call(a, c, fn) })`. The deferred queue is a
different contract (the caller gets a receipt, not the outcome), so it is a
separate type rather than a flag on `Retry`, and its terminal observer is
required so no outcome goes unreported.

### Consequences

- Retry only idempotent work, and pass the attempt context (`a`) to the gate
  so cancellation and readmission apply to each attempt.
- What is retried follows D-250, and the rule looks through a `*TaskError`: an
  inner gate's refusal is still a refusal
  ([table](retry-decorator.md#what-is-retried)).
- Once accepted, a deferred attempt does not inherit later cancellation of
  the HTTP handler that submitted it.
- A reusable policy is a `[]limitful.RetryOption` spread at each call site;
  later options override earlier ones
  ([recipe](retry-decorator.md#share-one-policy-across-a-service)). The
  round-2 devil's advocate asked for a policy value like Rust's `Retry`; the
  option slice gives the same "configure once" without a second type.

### What would change this decision

- A standard Go middleware contract for functions with arbitrary result types.

## GO-007 Whose context runs the work?

**Status:** Superseded by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) (owner decision 2026-12-23), which picks Option A. The earlier pick, Option C ([D-243](../../decisions.md#d-243-a-callers-deadline-bounds-running-work-where-the-language-keeps-it-separate-from-cancellation)), is kept below as history · **Affects:** controller, integrations, accumulators

> **Owner decision (answered 2026-12-22; kept as history).** *Question:* when a caller cancels a job that is
> already running, does `Do` return `ErrCancelled` at once, or when the
> callback returns? *Options:* (1) when the callback returns, because Go runs
> the callback on the caller's goroutine (this proposal; Rust's signal path
> in RS-007 behaves the same); (2) at once, as C# (D-226) and Python do,
> which needs a controller-owned goroutine per job. *Recommendation:* (1).
> *Would supersede:* none; it answers, for Go, the timing question recorded
> as open under D-226.
>
> *Second question:* what context does the running job get by default?
> *Options:* (1) detached from the caller's cancellation and deadline (this
> proposal); (2) detached from cancellation but keeping the caller's
> deadline (Option C below); (3) the caller's context unchanged (Option A).
> *Recommendation:* (1), with re-deriving the caller's deadline documented
> as the per-request opt-in ([controller.md](controller.md#who-stops-what)).
>
> *The other side (round-2 devil's advocate):* the strongest Go convention
> is that cancellation flows down; `database/sql`, `net/http` and gRPC all
> shed load on it, and `context.WithoutCancel` was added for after-response
> work, not as the default for request work. Dropping the deadline leaves
> the work unbounded unless every adapter remembers `WithExecutionTimeout`,
> and since `Do` holds the caller's goroutine until the callback returns,
> detaching buys the Go caller little. D-182 forbids stopping running work on
> cancellation; it does not forbid a deadline, so the reviewer asks the
> owner to weigh (2).

### Context

Closing a checkout tab should remove a queued payment. Once the payment has
started, a disconnected client must not interrupt it
([D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work)):
the caller's outcome becomes "cancelled" but the work runs to completion.
D-182 does not say **when** the caller learns that outcome; C# answers
"immediately" and asks the other bindings to confirm their timing.

### Options

#### Option A — forward the caller

The callback gets a context derived from the caller's, with its cancellation
and its deadline.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func forward(ctx context.Context, c limitful.Controller, write func(context.Context) error) error {
	return c.Do(ctx, write)
}
```

- **Pro:** most HTTP developers already pass the request context down.
- **Pro:** cancellation can promptly stop cooperative database calls.
- **Con:** a disconnected client aborts a half-finished payment, which
  violated D-182 until D-248 changed that rule.

#### Option B — separate execution scope

`Do` hands the callback a context derived with `context.WithoutCancel`,
cancelled only by the execution timeout.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func execute(caller context.Context, write func(context.Context) error) error {
	c, err := limitful.NewRateController(2, limitful.WithMaxQueued(20),
		limitful.WithExecutionTimeout(time.Second))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	return c.Do(caller, func(work context.Context) error { return write(work) })
}
```

- **Pro:** trace IDs and other request values survive; the request's
  cancellation and deadline do not.
- **Pro:** when `Do` returns, nothing Limitful started is still running.
- **Con:** a caller that cancels mid-execution waits until the callback
  returns before it gets `ErrCancelled`.

#### Option C — keep the deadline, drop the cancellation

The work context is detached from cancellation but inherits the caller's
deadline, so a request's own time budget also bounds its I/O. Today an
application gets this per call by re-deriving the deadline itself:

```go
package examples

import (
	"context"
	"database/sql"

	"github.com/MatanelGordon/Limitful/go"
)

func balance(ctx context.Context, c limitful.Controller, db *sql.DB, account string) (int, error) {
	return limitful.Call(ctx, c, func(work context.Context) (int, error) {
		if deadline, ok := ctx.Deadline(); ok {
			var cancel context.CancelFunc
			work, cancel = context.WithDeadline(work, deadline)
			defer cancel()
		}
		var cents int
		err := db.QueryRowContext(work, "SELECT cents FROM balances WHERE account = $1", account).Scan(&cents)
		return cents, err
	})
}
```

- **Pro:** a request's deadline bounds its own database call without a
  gate-wide `WithExecutionTimeout`.
- **Pro:** a disconnect (cancellation) still cannot abort a half-written
  payment.
- **Con:** a short caller deadline stops running work, which a reader of
  D-182 may not expect; as a default it would differ from C# (D-226), whose
  running work ignores the caller entirely.

### Comparison

| Criterion | A forward the caller | B detached work context | C keep deadline only |
| --- | --- | --- | --- |
| Simple-path ergonomics | Familiar | Use `work`, not the captured `ctx` | Use `work`; deadlines just apply |
| Advanced power | Caller can stop work | Execution timeout stops work | Caller deadline and execution timeout |
| Type-system friction | None | None | None |
| Ecosystem fit | Common in handlers | `context.WithoutCancel` (Go 1.21+) | `WithoutCancel` plus `WithDeadline` |
| Testability | Cancel and observe | Cancel from inside the callback | Advance past the deadline |
| Invariant safety | Violates D-182 | Satisfies D-182; slot held until return | D-182's wording holds; its intent is for the owner |

### Decision

Use A, with delivery at once ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)). The work's context derives directly from
the caller's, so values, cancellation and deadline all reach the work.

- The caller leaves while the job is queued: the job is removed and `Do`
  returns `ErrCancelled` at `Queued`.
- The caller leaves, or its deadline passes, while the job runs: the work's
  context is cancelled and `Do` returns `ErrCancelled` at `Executing`, both
  immediately. The slot stays taken until the function returns.
- The execution timeout cancels the work's context and waits for the function:
  an error is then `ErrTimedOut` at `Execution`, a `nil` is a success.

[controller.md](controller.md#who-stops-what) owns the behavior and the recipes.

### Why

Cancellation that flows down is the strongest Go convention: `database/sql`,
`net/http` and gRPC shed load on it. D-182 had forbidden it, and D-248 lifts
that in every binding: when the caller leaves, its work is told to stop. The
payment that must not stop halfway is the exception, and the caller says so
with `context.WithoutCancel(ctx)`, which is what that function was added for.

### Consequences

- The caller can return before its function does, so the work needs a
  [goroutine of its own](#go-009-which-runtime-and-language-floor). After an
  error, captured variables may still be written; `Call` returns values safely.
- A handler that lends out a `ResponseWriter` or a stream waits for the
  function before it returns ([integrations](integrations.md)).
- Batch items settle immediately on cancellation (D-187) and never cancel the
  batch, because the batch serves other callers too.

### What would change this decision

- Another change of the shared rule in D-248.

### Superseded decision (2026-12-22, Option C)

Use C ([D-243](../../decisions.md#d-243-a-callers-deadline-bounds-running-work-where-the-language-keeps-it-separate-from-cancellation)). Before launch, caller cancellation removes the job
(`ErrCancelled`, stage `Queued`). After launch, the work context comes from
`context.WithoutCancel(caller)`, re-armed with the caller's deadline if it has
one, plus the execution timer: it expires at whichever comes first. Caller
cancellation decides the eventual outcome (`ErrCancelled`, stage
`Executing`, value discarded) when the callback returns. A caller deadline
that passes while the job runs gives the same outcome, with
`context.DeadlineExceeded` as its cause; an execution timeout that fires
first is `ErrTimedOut`, stage `Execution`. No pass-through flag.

#### Why it was chosen

Go runs the admitted callback on the caller's goroutine (GO-009): `Do` is an
ordinary function call that waits for admission and then calls your
function. That is what lets a handler pass its `http.ResponseWriter`, a
borrowed buffer or a `*sql.Tx` into the job without copying, and what
guarantees that when `Do` returns, nothing the job captured is still in use.

To report `ErrCancelled` before the callback finishes, Limitful would have
to run every callback on a goroutine it owns so the caller could leave
early. The callback would then keep writing to a response writer or
transaction whose owner has already returned, a data race the compiler
cannot catch. So caller cancellation decides the running job's **outcome**,
as D-182 requires, but not the **moment**: `Do` returns when the work does.

The work context keeps request values because tracing and logging depend on
them. It drops the request's cancellation because D-182 says a caller's
cancellation never stops running work: a closed browser tab must not abort a
payment halfway. It keeps the request's deadline, as the devil's advocate
argued: the caller is held until the callback returns anyway, so a deadline
that stops the work costs the caller nothing, and without it running work was
unbounded unless every adapter remembered `WithExecutionTimeout`. D-243
records that D-182 governs cancellation, not deadlines, and that only Go,
whose context keeps the two apart, is affected.

#### Its consequences

- A short request deadline now also bounds shared work such as a payment.
  Work that must outlive the request's deadline needs a caller context
  without one, for example `context.WithoutCancel(ctx)` passed to `Do`, which
  also gives up removing the job while it is queued.
- HTTP and RPC adapters forward the earlier of the caller's deadline and the
  gate's execution timeout to the downstream call.
- A caller that must stop waiting at once can run `Do` in its own goroutine
  and `select` on its context; the job still completes and is still joined
  by `Close`.
- Batch items settle immediately on cancellation (D-187) because the batch
  has a separate owner; only the batch function's goroutine is joined.

#### What would have changed it

- Forwarding the caller's cancellation as well (Option A), the usual Go
  convention. That needs D-182 itself to change.
- The owner choosing immediate delivery for every binding; Go would then
  need a controller-owned goroutine per job and a rule forbidding callbacks
  from touching caller-owned values.

## GO-008 How does shutdown join?

**Status:** Accepted — owner decision 2026-12-22: Option C, in every binding ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)). What happens to running jobs is superseded by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) · **Affects:** every resource owner

> **Owner decision (answered 2026-12-22; kept as history).** *Question:* may the owner escalate a drain that is
> already in progress to cancel-pending (never the reverse)? *Options:*
> (1) no, the first mode wins, as Rust (RS-008) and Python (PY-013) specify
> today; (2) yes, `Drain` → `CancelPending` only, in every binding.
> *Recommendation:* (2), decided for all bindings at once; Go keeps (1)
> until then so shutdown behaves identically everywhere. *Would supersede:*
> new; it also settles the shared rule that D-227 asks for.
>
> *The other side (round-2 devil's advocate):* Go's two standard servers both
> escalate by the same owner, `http.Server.Shutdown` then `Close` and
> `grpc.Server.GracefulStop` then `Stop`, and operators write exactly that
> SIGTERM sequence; "first mode wins" forbids it, and a `Close` that can wait
> on a stuck job is a shutdown hang answered only by "run it in a goroutine".

### Context

When a service stops accepting orders, it decides whether queued orders run
([D-070](../../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending)).
Its host also needs to know when it is safe to close the database the jobs
were using. A health endpoint or supervisor may only want to watch.

### Options

#### Option A — blocking close and completion broadcast

`Close(mode)` returns when shutdown is complete; `Done()` is a channel closed
at the same moment.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func finish(c *limitful.RateController) {
	c.Close(limitful.Drain)
	<-c.Done()
}
```

- **Pro:** `defer c.Close(limitful.Drain)` works with no error-handling closure.
- **Pro:** any number of observers can `select` on `Done()`.
- **Con:** the join may take as long as the slowest running job; a host
  grace period must be added around it.

#### Option B — caller-bounded wait

`Shutdown(ctx) error`, like `http.Server`.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type server interface {
	limitful.Controller
	Shutdown(context.Context) error
}

func finish(ctx context.Context, s server) error {
	return s.Shutdown(ctx)
}
```

- **Pro:** fits a host with a fixed grace period; the timeout is in the
  return value.
- **Con:** a timeout neither proves that resources may be released nor says
  which jobs are still running.
- **Con:** callers tend to release the database anyway after a timeout.

#### Option C — Option A plus owner escalation

The same `Close` and `Done()`, but a later `Close(CancelPending)` upgrades a
drain in progress: queued jobs are cancelled and so, since D-248, are the
contexts of running ones. `Close` still joins them all.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func stopWithin(c *limitful.RateController, grace time.Duration) {
	go c.Close(limitful.Drain)
	select {
	case <-c.Done():
	case <-time.After(grace):
		c.Close(limitful.CancelPending) // under Option C: cancel every job, join the running ones
	}
}
```

- **Pro:** the standard SIGTERM sequence, drain first and then give up on
  what is left, in two calls the operator already knows.
- **Con:** it changes portable shutdown semantics, so Rust and Python would
  have to change with it; in Go alone it would make the same code behave
  differently per language.

### Comparison

| Criterion | A `Close` + `Done` | B `Shutdown(ctx)` | C A plus escalation |
| --- | --- | --- | --- |
| Simple-path ergonomics | `defer c.Close(mode)` | Handle an error | Same as A |
| Advanced power | Broadcast to observers | Built-in bound | Drain, then cancel what is left |
| Type-system friction | None | None | None |
| Ecosystem fit | `WaitGroup.Wait`, `ctx.Done()` | `http.Server.Shutdown` | `GracefulStop` then `Stop` |
| Testability | Wait on `Done()` | Assert error | Close twice |
| Invariant safety | Return means joined | Timeout leaves ownership unclear | Joined; never downgrades |

### Decision

Idempotent, blocking `Close(Drain)` or `Close(CancelPending)`, with `Done()`
for observers. A `Close(CancelPending)` made while a drain is in progress
escalates it: every job still queued is cancelled as a shutdown cancellation
([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
A `Close(Drain)` after cancel-pending changes nothing. Every `Close` call blocks
until the shutdown completes.

Running jobs ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped); before it, both modes let them finish):

- `Close(CancelPending)` cancels their contexts at once, or after
  `WithGracefulShutdownPeriod` when that is set.
- `Close(Drain)` waits for them without a limit. With the period, counted from
  the first `Close`, their contexts are then cancelled and so are the jobs
  still queued.
- Their callers hear `ErrCancelled` at `Executing`, caused by `ErrClosed`.

The owner confirmed on 2027-01-02 that a drain without a period waits for running
work, as in [D-070](../../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending).
D-248's "no period configured" rule, which stops running work at once, is about
cancel-pending.

Resources without a queue use `Close()`. Core close is a join, not a second
job outcome; asynchronous failures surface through events. An external
adapter whose final operation can fail (the OpenTelemetry observer unregisters its
queues) uses `Close() error`.

### Why

Shutdown has two audiences. The owner needs a join: when `Close` returns,
every accepted job has finished or was cancelled while queued, and every
compensation has run, so the database pool can be closed next. Observers
need a signal they can `select` on without owning anything. A blocking
`Close` plus a `Done()` channel gives each exactly that, in the shapes Go
developers already know from `sync.WaitGroup.Wait` and `ctx.Done()`.

A `Shutdown(ctx) error` bounds the host's wait, but when it returns
`context.DeadlineExceeded` it cannot say which jobs are still running, so it
invites releasing resources too early. A host that needs a grace period sets
`WithGracefulShutdownPeriod`, or runs `Close(Drain)` in a goroutine and calls
`Close(CancelPending)` when its own timer fires
([recipe](channels.md#shut-down-on-a-process-signal)).

Escalation is the sequence Go operators already write for
`http.Server.Shutdown` then `Close`, and for gRPC's `GracefulStop` then
`Stop`. It needed one cross-language rule so identical code shuts down the
same way everywhere; D-241 is that rule, and the C# implementation already
behaved this way.

### Consequences

- Never close synchronously from inside a callback the close is joining.
- A job that ignores its context still holds `Close` until it returns, although
  its caller has been told. The owner must not tear down dependencies
  until `Done()` closes.

### What would change this decision

- A neutral rule for a `Close` that stops waiting for a function that ignores
  its context (D-227 for C#).

## GO-009 Which runtime and language floor?

**Status:** Proposed; the part that ran the work on the caller's goroutine is superseded by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) · **Affects:** module, controller, testing

### Context

A team on the older supported Go release needs to share one gate between
functions returning different types. The repository scaffold declares Go
1.21; the Go team supports 1.26 and 1.27 at proposal time. Go has no async
runtime to choose: the question is the language floor and where admitted
callbacks run.

### Options

#### Option A — older Go and result-typed executor

Target 1.21 and expose a result-typed executor interface.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type executor[T any] interface {
	limitful.Controller
	Call(context.Context, func(context.Context) (T, error)) (T, error)
}

func load(ctx context.Context, e executor[int], read func(context.Context) (int, error)) (int, error) {
	return e.Call(ctx, read)
}
```

- **Pro:** builds on releases the Go team no longer supports.
- **Pro:** `e.Call(...)` appears in method completion.
- **Con:** each result type needs its own executor view, and 1.21 has no
  `synctest`, `errors.AsType` or range-over-func.

#### Option B — Go 1.26 gate

Target 1.26; the gate is untyped and `Call[T]` is a package-level generic
function.

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func fetch[T any](ctx context.Context, c limitful.Controller, read func(context.Context) (T, error)) (T, error) {
	return limitful.Call(ctx, c, read)
}

func task(err error) (*limitful.TaskError, bool) {
	return errors.AsType[*limitful.TaskError](err)
}
```

- **Pro:** one gate serves every result type.
- **Pro:** both supported releases have `errors.AsType`, `WaitGroup.Go`,
  iterators and a stable `testing/synctest`.
- **Con:** `Call` appears under the package in completion, not on the gate.

#### Option C — Go 1.27 concrete generic method

Use 1.27 generic methods on a concrete type.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type gate struct{ limitful.Controller }

func (g *gate) Call[T any](ctx context.Context, read func(context.Context) (T, error)) (T, error) {
	return limitful.Call(ctx, g, read)
}

func price(ctx context.Context, g *gate, lookup func(context.Context) (int, error)) (int, error) {
	return g.Call(ctx, lookup)
}
```

- **Pro:** `g.Call(...)` is discoverable on the concrete controller.
- **Con:** only 1.27 compiles it (the harness lists this block as
  1.27-only), and no interface can require a generic method, so adapters
  still need the package function.

### Comparison

| Criterion | A Go 1.21 | B Go 1.26 | C Go 1.27 |
| --- | --- | --- | --- |
| Simple-path ergonomics | Method per result type | `limitful.Call(ctx, c, fn)` | `g.Call(ctx, fn)` |
| Advanced power | Limited | Iterators, `AsType` | Same as B plus sugar |
| Type-system friction | View per instantiation | None | Interfaces cannot require it |
| Ecosystem fit | Unsupported releases | Both supported releases | Newest only |
| Testability | Manual time only | `synctest` | `synctest` |
| Invariant safety | Same | Same | Same |

### Decision

Use `go 1.26.0`. Every job runs on a goroutine of its own, started when the job
starts; a queued job has none ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)). Limitful's other goroutines
serve recurring workers, batch loops and probes.

*Superseded:* "Run admitted work on the caller's goroutine."

### Why

Go 1.26 is the oldest release the Go team supports at proposal time, and it
has everything the surface relies on: generic helper functions for
`Call[T]`, `errors.AsType` for typed matching, `sync.WaitGroup.Go`,
range-over-func iterators for fan-out, and a stable `testing/synctest`.
Targeting 1.21 would force an executor type per result type and lose
virtual-time tests; 1.27 generic methods cannot be required by an
interface, so adapters would still need the package function.

A caller who leaves must hear it at once while its function may still be
running, so the two cannot share a goroutine. The price is real: a stack trace
of the work no longer shows the handler that called `Do`, and `Do` returning
with an error no longer proves that the function has ended.

*Superseded:* running the callback on the caller's goroutine kept Go's ordinary
semantics. A stack trace showed the handler, a result never travelled through a
mailbox, and `Do` returning meant that the work was finished.

### Consequences

- The number of goroutines blocked in `Do` is the application's concern;
  Limitful bounds its queue and waiting room, not your goroutines. The
  [fan-out recipes](channels.md) show how to bound them.

### What would change this decision

- 1.26 leaving support (raise the floor), or a language change letting
  interfaces carry generic methods.

## GO-010 How do events reach Go consumers?

**Status:** Accepted — owner decision 2026-12-22: Option C ([D-242](../../decisions.md#d-242-a-queued-event-subscription-may-drop-telemetry-and-counts-what-it-drops)) · **Affects:** [observability](observability.md), deferred retry

> **Owner decision (answered 2026-12-22; kept as history).** *Question:* may a channel subscription drop
> non-terminal telemetry instead of blocking the goroutine that emitted it?
> *Options:* (1) never drop: a full channel blocks the emitter, today's
> contract; (2) drop non-terminal events and count them
> (`Subscription.Dropped()`), never terminal ones, with `WithObserver` staying
> synchronous and lossless. *Recommendation:* (1) until the neutral
> observability contract allows lossy telemetry; if it does, (2).
> *Would supersede:* new; needs a neutral amendment.
>
> *The other side (round-2 devil's advocate):* blocking a goroutine inside
> `Do` because a metrics consumer is slow inverts priorities. No Go telemetry
> path does this (`runtime/metrics`, the OpenTelemetry batch processor and
> Prometheus scraping are all best-effort); the Go idiom is `select` with a
> `default` and a dropped counter. Lossless delivery matters for one event,
> the deferred queue's `RetryFinished`, which already has its own required
> callback. A forgotten subscription that stalls every job is a liveness bug
> Go users do not expect from metrics.

### Context

The [observability contract](../../subsystems/observability.md) names Go
channels as a natural delivery form. Some events are the only record of an
outcome (the deferred retry's terminal receipt), so dropping an event on
overflow could lose a result.

### Options

#### Option A — synchronous observer

A callback installed at construction with `WithObserver`.

```go
package examples

import (
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func observed(log *slog.Logger) (*limitful.RateController, error) {
	return limitful.NewRateController(8, limitful.WithMaxQueued(100),
		limitful.WithObserver(func(e limitful.Event) {
			log.Info("billing", "kind", e.Kind)
		}))
}
```

- **Pro:** captures even the first event, emitted during construction.
- **Pro:** tests can record events without a pump goroutine.
- **Con:** a slow callback delays the goroutine that emitted the event.

#### Option B — channel subscription

`Subscribe(buffer)` returns a channel the consumer drains.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func watch(ctx context.Context, c *limitful.RateController, record func(limitful.Event)) {
	sub := c.Subscribe(16)
	defer sub.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-sub.Events:
			if !ok {
				return
			}
			record(e)
		}
	}
}
```

- **Pro:** consumers `select` on events and shutdown together.
- **Pro:** an explicit buffer absorbs bursts.
- **Con:** a full channel blocks delivery until it is drained or stopped.

#### Option C — lossy channel with a drop counter

A full subscription drops non-terminal events and counts them; terminal
receipts still go through the required deferred-retry callback.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

// lossySubscription models Option C: sends never block the emitter.
type lossySubscription interface {
	Events() <-chan limitful.Event
	Dropped() uint64
	Stop()
}

func exportQueueEvents(ctx context.Context, sub lossySubscription, record func(limitful.Event), dropped func(uint64)) {
	defer sub.Stop()
	for {
		select {
		case <-ctx.Done():
			dropped(sub.Dropped())
			return
		case e, ok := <-sub.Events():
			if !ok {
				return
			}
			record(e)
		}
	}
}
```

- **Pro:** a slow or forgotten consumer can never stall a job.
- **Pro:** matches every Go telemetry pipeline's best-effort contract.
- **Con:** the observability contract today promises no silent loss, so the
  owner must first separate lossy telemetry from terminal events.

### Comparison

| Criterion | A observer | B channel | C lossy channel |
| --- | --- | --- | --- |
| Simple-path ergonomics | One option | Loop with `select` | Same as B |
| Advanced power | Inline filtering | Fan-in with other channels | Same as B, plus a drop count |
| Type-system friction | None | None | None |
| Ecosystem fit | `slog` handlers, metrics callbacks | Collector goroutines | OTel batch processor, `runtime/metrics` |
| Testability | Append to a slice | Read in order | Read in order; assert drops |
| Invariant safety | Never drops; panics isolated | Never drops; backpressure | Drops non-terminal events; needs a neutral amendment |

### Decision

Use C ([D-242](../../decisions.md#d-242-a-queued-event-subscription-may-drop-telemetry-and-counts-what-it-drops)). Keep both forms: `Subscribe(buffer)` for channel consumers and
`WithObserver` for immediate instrumentation. A subscription whose channel
is full drops the new event instead of blocking the emitter, and
`Subscription.Dropped()` counts every event it dropped. `WithObserver` is
synchronous and never drops. Deliver outside locks. Logging is an
application observer, not a core feature.

### Why

Go has two natural delivery shapes, and each fits a different consumer. A
long-lived collector (an exporter goroutine, a test reading events in
order) wants a channel it can `select` on beside its shutdown signal.
Instrumentation that must see the very first event wants a callback
installed before the owner starts, because a subscription only exists after
`New` returns. Keeping both costs one option and one method.

Blocking a goroutine inside `Do` because a metrics reader is slow inverts
priorities, and a forgotten subscription that stalls every job is a
liveness bug Go users do not expect from telemetry. Go's own telemetry paths
are best-effort: `runtime/metrics`, the OpenTelemetry batch processor and
Prometheus scraping. Dropping loses no outcome: every caller still gets its
result from `Do`, and the one event that is the only record of an outcome,
the deferred queue's `RetryFinished`, also reaches its required callback.
A consumer that needs every event uses `WithObserver`. Core never logs:
`slog` is a three-line observer written with the application's own logger.

### Consequences

- Size the buffer for bursts and export `Dropped()` beside the events, so
  loss is visible.
- Owner-specific snapshot types report only the fields each owner can know;
  the shared `Event` envelope lets one collector serve every owner, with
  `Kind` selecting relevant fields.
- Constants keep the contract's stems (`Wait`, `Drain`, `Queued`, event
  kinds such as `ItemComplete`) in distinct Go types per family, so an
  overflow policy cannot be passed as a shutdown mode. Log the stable
  `String()` spelling, not the number.
- Round 2 (S10) sharpened the rule: a family whose bare stem would be
  ambiguous at a call site, or that is library vocabulary rather than a
  contract name, is prefixed with its type: `RetryPriorityFull`,
  `RetryPriorityNone`, `RetryPriorityProbabilistic`, `SamplingImmediate`,
  `SamplingDeferred`, `OverMaxReject`, `OverMaxRunAlone`, `EstimateComputed`,
  `EstimateStatistical`, `UnboundedWait`. Event kinds stay bare: they are
  contract names and are read inside `switch e.Kind`, where `Failed` and
  `Sample` are unambiguous.

### What would change this decision

- A neutral rule on event ordering that a dropping channel could not keep.

## GO-011 Does Go need ParallelWorkers?

**Status:** Proposed · **Affects:** [parallel workers](parallel-workers.md), rate

### Context

An indexing service can run four consumers over a channel in a few lines of
Go. Does a worker utility add anything, especially when the desired number
of workers changes under load? TypeScript omitted it because JavaScript
cannot run functions in parallel
([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers));
Go can.

### Options

#### Option A — fixed consumers

Plain goroutines over a channel, gated by a controller.

```go
package examples

import (
	"context"
	"sync"

	"github.com/MatanelGordon/Limitful/go"
)

func drain(ctx context.Context, c limitful.Controller, ids <-chan string, index func(context.Context, string) error, report func(error)) {
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for id := range ids {
				err := c.Do(ctx, func(work context.Context) error { return index(work, id) })
				if err != nil {
					report(err)
				}
			}
		})
	}
	wg.Wait()
}
```

- **Pro:** the channel owner decides when indexing ends, with no library.
- **Pro:** four consumers bound concurrent submissions to the gate.
- **Con:** scaling the count at runtime, retiring one busy worker and
  holding the count when a sampler fails are left to the application.

#### Option B — supervised recurring calls

`ParallelWorkers` repeatedly invokes one function with a sampled count.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func reconcile(ctx context.Context, poll func(context.Context) error) error {
	w, err := limitful.NewParallelWorkers(poll, 6)
	if err != nil {
		return err
	}
	return w.Run(ctx)
}
```

- **Pro:** the recurring body owns its input source; the utility owns count
  changes and graceful retirement.
- **Pro:** a work failure is reported and the loop continues (D-176).
- **Con:** polling must be paced, and each invocation must eventually return.

### Comparison

| Criterion | A fixed consumers | B `ParallelWorkers` |
| --- | --- | --- |
| Simple-path ergonomics | Excellent for fixed counts | One constructor and `Run` |
| Advanced power | Manual | Sampled scaling, min and max |
| Type-system friction | None | None |
| Ecosystem fit | Idiomatic Go | Like a supervised pool |
| Testability | Close the channel | Snapshot and events |
| Invariant safety | Application's job | INV-8 and D-183 built in |

### Decision

Keep `ParallelWorkers` as a caller-owned, blocking `Run(ctx)`. The docs
recommend Option A for fixed counts over a stream.

### Why

A fixed set of consumers over a channel is idiomatic Go and needs no
library; the page says so and shows it. What `for range n { wg.Go(...) }`
cannot do is change `n` while running. Scaling down must retire one worker
after its current invocation returns without disturbing the others (INV-8),
scaling up must never pass `maxWorkers`, and a failing or slow sampler must
hold the current count rather than collapse it (D-183). Those rules are easy
to get wrong and identical in every service, so the utility owns them.

TypeScript's reason for omitting the utility, no parallelism, does not
apply to Go. A blocking `Run(ctx)` is how Go code usually runs a long-lived
loop under a context.

### Consequences

- Cancelling `Run`'s context cancels the running invocations
  ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped));
  `Close()` lets them finish.
- No second submit interface: the work function fetches its own input. A
  channel-fed pool is a work function that receives one job per invocation
  ([recipe](parallel-workers.md#scale-consumers-of-a-channel)); the channel's
  capacity is the backpressure and the sampler resizes from its backlog.
  The round-2 devil's advocate asked for `limitful.Consume(ctx, in, fn)`; the
  recipe shows the same shape without a second API.

### What would change this decision

- A standard resizable recurring executor in Go's ecosystem implementing
  INV-8 and D-176.

## GO-012 How should batching reply?

**Status:** Proposed · **Affects:** both accumulators

### Context

Each HTTP request inserts one row, and the service wants one bulk `INSERT`
for many of them. Each accepted row still needs its own outcome. One caller
leaving should neither cancel its neighbors nor leave its row to run later
([D-187](../../decisions.md#d-187-accumulator-item-and-instance-signals-have-distinct-effects)).

### Options

#### Option A — channel chunks

A single producer slices a channel into chunks and writes them.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func chunks(ctx context.Context, c limitful.Controller, in <-chan int, write func(context.Context, []int) error, report func([]int, error)) {
	batch := make([]int, 0, 32)
	flush := func() {
		err := c.Do(ctx, func(work context.Context) error { return write(work, batch) })
		report(batch, err)
		batch = make([]int, 0, 32)
	}
	for id := range in {
		batch = append(batch, id)
		if len(batch) == cap(batch) {
			flush()
		}
	}
	if len(batch) > 0 {
		flush()
	}
}
```

- **Pro:** one owner bounds the slice and flushes at end of input.
- **Pro:** the gate still limits physical writes across producers.
- **Con:** no idle flush, no removal of a cancelled row and no per-row
  receipt for independent callers.

#### Option B — blocking Submit

Every caller blocks in `Submit(ctx, row)` and gets its own `(O, error)`.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func insert(ctx context.Context, a *limitful.AsyncAccumulator[string, int], row string) (int, error) {
	return a.Submit(ctx, row)
}
```

- **Pro:** each insert returns its own generated ID or error.
- **Pro:** the batch outlives any single cancelled caller.
- **Con:** consecutive calls from one goroutine cannot fill a batch; a batch
  never holds more rows than there are goroutines blocked in `Submit`.

#### Option C — non-blocking Enqueue with a receipt

Admission happens at once; a receipt with a `Done()` channel settles when
the batch replies. Added in round 2 beside `Submit`.

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func importPartition(ctx context.Context, a *limitful.AsyncAccumulator[string, int], rows []string) error {
	receipts := make([]*limitful.Receipt[int], 0, len(rows))
	var errs []error
	for _, row := range rows {
		r, err := a.Enqueue(ctx, row) // ErrQueueFull is still immediate
		if err != nil {
			errs = append(errs, err)
			continue
		}
		receipts = append(receipts, r)
	}
	for _, r := range receipts {
		if _, err := r.Result(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
```

- **Pro:** one goroutine (a Kafka partition, a file reader) fills batches to
  `maxBatchSize`; this is where channels genuinely help.
- **Pro:** admission and cancellation are unchanged: the `ctx` given to
  `Enqueue` still removes a queued row (INV-7), and dropping a receipt is the
  D-182 discard of a result, never of the work.
- **Con:** a second submission method; the caller must bound outstanding
  receipts (the queue bound does, but a window keeps memory flat).

### Comparison

| Criterion | A channel chunks | B blocking `Submit` | C `Enqueue` receipt |
| --- | --- | --- | --- |
| Simple-path ergonomics | Good for one producer | Same shape as `Call` | Two steps: enqueue, then read |
| Advanced power | Manual | Keyed correlation, compensation, controller | Same as B, from one goroutine |
| Type-system friction | None | `Outcome[O]` in the batch function | `*Receipt[O]` |
| Ecosystem fit | Pipelines | DataLoader-style batching | Kafka producer delivery reports |
| Testability | Feed and close | Submit concurrently | Enqueue in a loop |
| Invariant safety | INV-7 and D-188 manual | Removable queue, per-caller signals | Same as B |

### Decision

Keep `AsyncAccumulator[I, O]` with a blocking `Submit` as the simple path,
and add `Enqueue(ctx, input) (*Receipt[O], error)` for single-producer
streams (changed in round 2). The batch function returns positional
`[]Outcome[O]` plus one batch error; keyed correlation is optional.

### Why

An accumulator exists so that many independent callers can share one bulk
call while each still gets its own answer. A channel chunker is the right
tool when one producer owns a stream and nobody waits for a per-row reply,
and the docs show it. It cannot tell caller 17 "your row failed validation"
while caller 18 gets "inserted as 42", cannot remove a cancelled caller's
row from a batch that has not started (INV-7), and cannot run compensation
once per affected batch (D-188).

A blocking `Submit(ctx, row) (O, error)` returns exactly what that caller
needs, in the same `(T, error)` shape as `Call`. The batch function's two
results express both failure kinds directly: a batch error fails everyone
("the transaction rolled back"), and an `Outcome` with `Err` fails one row.

Round 2 showed the cost of `Submit` alone: batch size is capped by the number
of concurrent submitters, so a single stream reader configured for 500-row
batches got 8-row batches. The devil's advocate was right that a receipt is
the Go answer there, so `Enqueue` joins `Submit`. Admission stays immediate
and the item's `ctx` keeps its meaning, so no invariant moves.

### Consequences

- Call `Submit` from concurrent producers, then drain. The first item never
  owns the batch context.
- `BatchOptions[I, O]` holds the two hooks whose types depend on the batch;
  a non-generic option would accept the wrong row type, and generic size
  options would force type arguments on simple calls.

### What would change this decision

- A one-way ingest contract with no caller receipts or compensation.

## GO-013 Is weighted batching just an option?

**Status:** Proposed · **Affects:** [weighted accumulator](weighted-async-accumulator.md)

### Context

A message broker caps uploads at 4096 bytes; an embedding model caps a
request at 8000 tokens. Counting messages cannot enforce either cap. INV-9
requires checking the next item's weight **before** appending it, with one
exception: in flexible mode a single over-max item may run alone
([D-051](../../decisions.md#d-051-a-single-over-max-item-runs-alone-in-flexible-mode-is-blocked-in-strict-mode)).

### Options

#### Option A — byte-bounded channel loop

The producer packs a channel into byte-bounded batches itself.

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func pack(ctx context.Context, c limitful.Controller, in <-chan string, send func(context.Context, []string) error, report func([]string, error)) {
	emit := func(items []string) {
		report(items, c.Do(ctx, func(work context.Context) error { return send(work, items) }))
	}
	var batch []string
	used := 0
	for s := range in {
		n := len(s)
		if n == 0 || n > 4096 {
			report([]string{s}, errors.New("invalid payload size"))
			continue
		}
		if n > 4096-used {
			emit(batch)
			batch, used = nil, 0
		}
		batch = append(batch, s)
		used += n
	}
	if len(batch) != 0 {
		emit(batch)
	}
}
```

- **Pro:** each size is checked before appending, in plain Go.
- **Pro:** the gate still limits parallel uploads.
- **Con:** timed flush, per-caller receipts and removal of cancelled items
  are left to the producer.

#### Option B — optional weight on a shared type

`AsyncAccumulator` gains optional `MaxBatchWeight` and `Weight` settings.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

type limits[I any] struct {
	MaxBatchWeight int
	Weight         func(I) int
}

type configure func(limits[string]) (*limitful.AsyncAccumulator[string, int], error)

func packets(build configure) (*limitful.AsyncAccumulator[string, int], error) {
	return build(limits[string]{MaxBatchWeight: 4096, Weight: func(s string) int { return len(s) }})
}
```

- **Pro:** one return type for both modes; lifecycle and options are shared.
- **Con:** a caller can set the limit without a weight function (or the
  reverse) and get a configuration that looks valid but enforces nothing.

#### Option C — distinct constructor

`NewWeightedAsyncAccumulator(batch, maxBatchWeight, weight, interval, overMax, ...)`.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func packets(send func(context.Context, []string) ([]limitful.Outcome[int], error)) (*limitful.WeightedAsyncAccumulator[string, int], error) {
	return limitful.NewWeightedAsyncAccumulator(send, 4096, func(s string) int { return len(s) }, 10*time.Millisecond, limitful.OverMaxReject,
		limitful.WithMaxQueued(500))
}
```

- **Pro:** the limit and the weight function are required positional
  arguments; the compiler refuses a call without them.
- **Pro:** the name maps directly to the shared utility in every binding.
- **Con:** one more exported type and constructor to document.

### Comparison

| Criterion | A channel loop | B optional weight | C distinct constructor |
| --- | --- | --- | --- |
| Simple-path ergonomics | Hand-written | One constructor | One constructor |
| Advanced power | Whatever you write | Shared options | Shared options plus over-max policy |
| Type-system friction | None | Pair validated at runtime | Pair required by signature |
| Ecosystem fit | Pipelines | Fewer types | Named utility, cross-language |
| Testability | Test your loop | Same engine | Same engine |
| Invariant safety | INV-9 by hand | Incomplete pair possible | INV-9 enforced, pair required |

### Decision

Keep `WeightedAsyncAccumulator` as a typed facade over the same batching
engine, with `maxBatchWeight`, `weight`, the accumulation interval and the
over-max policy positional, because none has a default (GO-004). The policy values are
`OverMaxReject` and `OverMaxRunAlone` (renamed from `Strict` and `Flexible`
in round 2).

### Why

A batch bounded by bytes or tokens is a different safety contract from one
bounded by count: the weight limit is a hard ceiling the receiving system
enforces, and exceeding it fails the whole request. If weighting were an
optional pair of settings, a caller could set the limit, forget the weight
function and ship a configuration that looks valid while enforcing nothing.
A distinct constructor makes both required positional arguments, so the
compiler refuses an incomplete policy, and makes the over-max choice
explicit.

Both types share one engine, so cancellation, receipts, events and shutdown
behave identically. A channel loop can do the arithmetic, and the docs show
one, but the timed flush, receipts and cancellation are the hard part.

On names: naming-contract Rule 2 takes option values from the TypeScript
docs, which say `reject` and `run-alone`, as Rust (`Reject`, `RunAlone`) and
Python do. A bare `limitful.Reject` already means the overflow policy, so Go
prefixes the family: `OverMaxReject`, `OverMaxRunAlone`, which also says what
happens instead of `Flexible`. The devil's advocate's alternative, one
`WithWeight(max, fn)` option taking the pair together, would also prevent an
incomplete pair; the constructor stays because it maps one-to-one to the
utility name in every binding.

### Consequences

- Same `Submit`, `Enqueue`, events, cancellation and close as
  `AsyncAccumulator`; no invented over-max default.
- For the owner: the neutral utility page says `Strict`/`Flexible`
  while TypeScript says `reject`/`run-alone`; Go, Rust and Python follow
  TypeScript. The neutral page should adopt one spelling.

### What would change this decision

- Evidence that callers routinely switch weighting on and off at runtime.

## GO-014 Should Probe stream readings?

**Status:** Proposed · **Affects:** [probe](probe.md), adaptive policy

### Context

Two handlers may ask for a quota reading between refreshes. Both need the
same last successful value, even after a later measurement failed
([D-168](../../decisions.md#d-168-probe-retains-the-latest-successful-value-with-freshness-metadata)),
not successive messages from a queue.

### Options

#### Option A — sample channel

A goroutine measures and sends each sample on a channel.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type sample struct {
	Value int
	Err   error
}

func stream(ctx context.Context, c limitful.Controller, read func(context.Context) (int, error), out chan<- sample) {
	defer close(out)
	for ctx.Err() == nil {
		n, err := limitful.Call(ctx, c, read)
		select {
		case out <- sample{n, err}:
		case <-ctx.Done():
			return
		}
		select {
		case <-time.After(time.Second):
		case <-ctx.Done():
			return
		}
	}
}
```

- **Pro:** each refresh re-enters the quota service's gate.
- **Pro:** one consumer receives both values and failures in order.
- **Con:** readers compete for samples, and a slow reader delays the next
  refresh.

#### Option B — retained value

`NewProbe` keeps the last good value with freshness metadata.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func capacity(read func(context.Context) (int, error)) (*limitful.Probe[int], error) {
	return limitful.NewProbe(read, time.Second)
}
```

- **Pro:** any number of handlers read without consuming or blocking.
- **Pro:** the snapshot distinguishes stale data from no data at all.
- **Con:** monitoring starts at construction and needs an explicit close.

#### Option C — retained value plus a latest-wins wake-up

Option B plus `Changed() <-chan struct{}`, a channel that is closed at the next
published refresh: the Go form of Rust's `tokio::sync::watch`. Raised by the
round-2 devil's advocate, who noted that Option A is not what a Go developer
would propose.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func resizeOnQuota(ctx context.Context, quota *limitful.Probe[int], resize func(int)) {
	for {
		changed := quota.Changed() // before reading, or a refresh can be missed
		if v, ok := quota.Current(); ok {
			resize(v)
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

- **Pro:** a reader reacts to a new reading without polling or racing a
  generic event stream, and a slow reader never blocks a refresh.
- **Con:** one more method; intermediate readings are coalesced, and a reader
  must call it before reading the value. Both must be documented.

### Comparison

| Criterion | A sample channel | B retained value | C retained value + `Changed()` |
| --- | --- | --- | --- |
| Simple-path ergonomics | Write the loop | `Current()` | `Current()` |
| Advanced power | Full history to one reader | Freshness, scheduler sharing | B plus wake-ups |
| Type-system friction | Sample struct | `Probe[T]` | `Probe[T]` |
| Ecosystem fit | Pipelines | `atomic.Value`-style caches | `watch` channels, `sync.Cond` replacements |
| Testability | Read the channel | Snapshot under fake time | Same as B |
| Invariant safety | Readers block producer | Readers independent | Readers independent |

### Decision

Keep `Probe[T]` with `Current`, `Snapshot`, a latest-wins `Changed()` (added
in round 2), `History` and a shared `ProbeScheduler` from `ProbeFactory`.
Construction starts monitoring; `Close` stops it. `Changed()` returns a channel
that the next refresh closes, rather than one channel that holds a pending
notification: a notification reaches one reader, a closed channel wakes them
all. A reading is fresh for three intervals, a Go choice that matches what
[D-264](../../decisions.md#d-264-typescript-probe-behavior-timeouts-freshness-and-events)
sets for TypeScript.

### Why

A probe answers "what is the latest known value, and how fresh is it?" for
many readers at once. A channel delivers each value to exactly one
receiver, so three handlers checking quota would race for samples, and a
slow reader would hold up the next refresh. A retained value lets any
number of readers look at the same result without consuming it.

Refreshing starts at construction, so the first reading is already in
flight before the first handler asks; requiring a separate `Run` would only
move that moment. The next refresh is scheduled after the previous one
finishes rather than on a fixed ticker, so a slow dependency always gets
the full rest interval instead of back-to-back calls. Readers who want to
react to a new value select on `Changed()`, which coalesces readings so a
slow reader can never hold up the schedule.

### Consequences

- Close the probe, or the factory that owns its scheduler. Subscribe for
  changes, not for reads.

### What would change this decision

- Lossless history becoming the primary use case rather than freshness.

## GO-015 What should carry many results?

**Status:** Proposed · **Affects:** [channels](channels.md), integrations

### Context

Catalog code needs three different "many calls" shapes: the first matching
price, every price for a page, and repricing a 200,000-row export. Python
offers `controller.map(fn, items)`; Rust maps a stream through
`controller.run` with `buffer_unordered(n)`. Starting a goroutine per input before admission can exhaust memory
even though the controller's own queue is bounded.

### Options

#### Option A — synchronous callback

A plain loop calls the gate once per input.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func scan(ctx context.Context, c limitful.Controller, ids []string, visit func(context.Context, string) error) error {
	for _, id := range ids {
		err := c.Do(ctx, func(work context.Context) error { return visit(work, id) })
		if err != nil {
			return err
		}
	}
	return nil
}
```

- **Pro:** the first error stops new submissions; memory is constant.
- **Con:** calls run one at a time, so independent lookups never overlap.

#### Option B — bounded fan-out with channel fan-in

A fixed number of producers send results on a channel.

```go
package examples

import (
	"context"
	"sync"

	"github.com/MatanelGordon/Limitful/go"
)

type price struct {
	ID    string
	Cents int
	Err   error
}

func prices(ctx context.Context, c limitful.Controller, ids []string, read func(context.Context, string) (int, error)) <-chan price {
	out := make(chan price, len(ids))
	lookup := limitful.Wrap(c, read)
	var wg sync.WaitGroup
	for shard := range 4 {
		wg.Go(func() {
			for i := shard; i < len(ids); i += 4 {
				n, err := lookup(ctx, ids[i])
				out <- price{ids[i], n, err}
			}
		})
	}
	go func() {
		wg.Wait()
		close(out)
	}()
	return out
}
```

- **Pro:** four producers bound the pressure on admission.
- **Pro:** one buffered slot per result means no sender is ever stranded.
- **Con:** memory grows with the input length; results arrive out of order.

#### Option C — pull with range

An `iter.Seq2` performs one call per iteration.

```go
package examples

import (
	"context"
	"iter"

	"github.com/MatanelGordon/Limitful/go"
)

func prices(ctx context.Context, c limitful.Controller, ids []string, read func(context.Context, string) (int, error)) iter.Seq2[int, error] {
	lookup := limitful.Wrap(c, read)
	return func(yield func(int, error) bool) {
		for _, id := range ids {
			if !yield(lookup(ctx, id)) {
				return
			}
		}
	}
}
```

- **Pro:** the next lookup starts only when the loop asks for it.
- **Pro:** `break` leaves no goroutine behind.
- **Con:** reads are serial.

#### Option D — export a Map helper

Limitful exports `Map`, a bounded fan-out over an `iter.Seq` that yields
results as they complete.

```go
package examples

import (
	"context"
	"iter"

	"github.com/MatanelGordon/Limitful/go"
)

func failedQuotes(ctx context.Context, pricing limitful.Controller, skus iter.Seq[string], price func(context.Context, string) (int, error)) int {
	failed := 0
	for q := range limitful.Map(ctx, pricing, 16, skus, price) {
		if q.Err != nil {
			failed++
		}
	}
	return failed
}
```

- **Pro:** one call, like Python's `controller.map`, with constant memory
  and early exit that joins running calls.
- **Pro:** the stop, cancel and drain choreography lives in one tested place
  instead of in every service that copies it.
- **Con:** fixes completion order, early-exit behavior and the result type
  (`MapResult[I, O]`) for every caller; ordered or differently shaped
  variants still start from the explanation in channels.md.

### Comparison

| Criterion | A loop | B channel fan-in | C `iter.Seq2` | D exported `Map` |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | Trivial | Twenty lines | Ten lines | One call |
| Advanced power | Serial | Concurrent, bounded producers | Lazy, early stop | Concurrent, lazy input, early-exit join |
| Type-system friction | None | Result struct | `Seq2` | `MapResult[I, O]` |
| Ecosystem fit | Plain Go | Channels | `iter` | `iter` plus a gate; nothing in `errgroup` or `conc` yields through admission |
| Testability | Direct | Drain the channel | Range it | Range it |
| Invariant safety | Constant memory | Memory per input | Constant memory | Constant memory; every input accounted for |

### Decision

Export `limitful.Map(ctx, c, workers, inputs, fn) iter.Seq[MapResult[I, O]]`
(changed in round 2), with exactly the semantics channels.md documents:
completion order, at most `workers` submissions, constant memory, one result
per input even after the context ends, early exit that cancels every outstanding call and waits for it
(before [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped): cancelled queued calls and joined running ones), and a panic
for `workers < 1`. Keep the channel and `iter.Seq2` recipes for the
shapes `Map` does not cover.

### Why

The first proposal taught `Map` as a 45-line recipe because each shape of
"many calls" needs different ordering and early-exit rules. The round-2
devil's advocate showed why that was the wrong trade for this one shape: the
recipe's stop channel, deferred drain and feeder early return are each easy
to drop when pasted, no ecosystem function fans out **through admission**
and yields results (`errgroup` and `conc` do neither), and the record's own
"what would change" (teams copying it unchanged) was guaranteed by
publishing it as a recipe.

So the large-input case gets one exported function with one documented
contract, and the other shapes stay recipes: a buffered page when results
must travel on a channel, and `iter.Seq2` when a search should stop at the
first match without prefetching. The controller's bounded queue protects the
controller; `Map`'s `workers` bounds the goroutines in front of it, which the
controller cannot see.

### Consequences

- `MapResult[I, O]` is a new exported type, named to avoid a generic
  `Result` that other bindings use for outcomes.
- Bound producers separately from the controller; `Map` never abandons
  accepted jobs when a consumer stops.

### What would change this decision

- Evidence that most callers need input order, which would make an ordered
  variant the default.

## GO-016 Which integrations live in core?

**Status:** Proposed · **Affects:** [integrations](integrations.md), Redis, observability

### Context

An HTTP-only application should not have to download Redis and telemetry
modules to limit requests. [ADR-0003](../../../.adr/0003-native-language-package-roots.md)
keeps the Go module root, and [D-091](../../decisions.md#d-091-otel-is-a-separate-opt-in-package-per-language)
keeps telemetry dependencies out of core packages.

### Options

#### Option A — single module with subpackages

Adapters live as packages inside the core module.

```go
package examples

import (
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

type transport struct {
	Base       http.RoundTripper
	Controller limitful.Controller
}

func checkout(c limitful.Controller) transport {
	return transport{Base: http.DefaultTransport, Controller: c}
}
```

- **Pro:** standard-library adapters (HTTP transports, `slog`) need no
  extra dependency, and one tag versions everything.
- **Con:** a third-party adapter's requirements would land in every
  application's module graph, used or not.

#### Option B — separate modules

Heavy adapters are their own modules with their own `go.mod`.

```go
package examples

import (
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/redis/go-redis/v9"
)

func membership(client redis.UniversalClient) (*lfredis.RedisHealthcheck, error) {
	return lfredis.NewRedisHealthcheck(client, "checkout")
}
```

- **Pro:** only Redis users download go-redis.
- **Pro:** each integration can follow its client's supported versions.
- **Con:** every module needs its own tags and compatibility tests.

### Comparison

| Criterion | A one module | B separate modules |
| --- | --- | --- |
| Simple-path ergonomics | One `go get` | One `go get` per integration |
| Advanced power | Same | Independent versions |
| Type-system friction | None | None |
| Ecosystem fit | Standard-library adapters | `otelhttp`-style contrib modules |
| Testability | One suite | Suite per module |
| Invariant safety | Dependency graph grows | Core stays dependency-free |

### Decision

Keep the core module standard-library only. HTTP and `slog` are recipes;
`errgroup` and `conc` are used at call sites. Redis, gRPC, OpenTelemetry and
Prometheus are separate modules.

### Why

Go modules version requirements per module, not per package. With module
graph pruning (Go 1.17+) an application that never imports a `redis`
subpackage would not compile go-redis, and `govulncheck` reports only
reachable code, so download size is not the argument (round 2 corrected the
first rationale). The argument is versioning: if the core module required
go-redis, grpc and the OpenTelemetry SDK, every core release would pin a
minimum of each, an application's `go.mod` would list them, and a major
version of any client would force a core major. Separate modules let each
adapter follow its client's supported versions while the core module's
`go.mod` stays standard-library only.

Integrations that need only the standard library stay recipes because each
application tunes them (status codes, body limits, retry headers), and a
short recipe is easier to adapt than an option set. `errgroup` and `conc`
need no adapter: their goroutines simply call `Do`.

### Consequences

- Tag by module directory (`go/v1.0.0`, `go/redis/v1.0.0`).
- Test each adapter against the supported core versions.

### What would change this decision

- An integration becoming dependency-free, which could then move into core.

## GO-017 Can synctest replace Clock?

**Status:** Proposed · **Affects:** [testing](testing.md), every timed owner

### Context

Tests need to replay a minute of rate limiting instantly and assert what
happens at exact instants. An application may also run a capacity
simulation outside any test. [D-103](../../decisions.md#d-103-the-clock-is-public-api)
makes the clock public API, not only a test technique. Go 1.25+ ships
`testing/synctest`, and Rust and Python ship a `ManualClock`.

### Options

#### Option A — public Clock plus a shipped ManualClock

`WithClock` accepts any `Clock`; `limitfultest.ManualClock` moves only when
the test or simulation advances it.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

func replayDay(ctx context.Context, sync func(context.Context) error) error {
	clock := limitfultest.NewManualClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	c, err := limitful.NewThroughputController(60, time.Hour, limitful.FixedWindow(),
		limitful.WithMaxQueued(60), limitful.WithClock(clock))
	if err != nil {
		return err
	}
	defer c.Close(limitful.Drain)
	for range 24 {
		if err := c.Do(ctx, sync); err != nil {
			return err
		}
		clock.Advance(time.Hour)
	}
	return nil
}
```

- **Pro:** exact stepping in tests and simulations with no test runtime.
- **Pro:** nobody re-implements a timer heap; the name matches Rust and Python.
- **Con:** one more package to maintain, and users must pass the same clock
  to every owner that should agree.

#### Option B — standard time only

No clock option; tests run inside a `synctest` bubble.

```go
package examples

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func TestPeriod(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1),
			limitful.WithExecutionTimeout(time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		err = c.Do(t.Context(), func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		if err == nil {
			t.Fatal("missing execution timeout")
		}
	})
}
```

- **Pro:** production timer code runs unchanged, and your own `time.Sleep`
  calls are virtual too.
- **Con:** time jumps as soon as every goroutine blocks, so asserting the
  state at 999 ms is awkward.
- **Con:** only inside a `testing.T`; a simulation cannot use it, and D-103
  would have to be superseded.

#### Option C — public Clock, bring your own

Keep `WithClock` but ship no implementation besides the system clock.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func replay(clock limitful.Clock) (*limitful.RateController, error) {
	return limitful.NewRateController(2, limitful.WithMaxQueued(10), limitful.WithClock(clock))
}
```

- **Pro:** smallest surface; the same clock can drive several controllers.
- **Con:** every team writes and debugs a manual clock; round 1 found that
  getting tie ordering and firing outside the lock right takes about sixty
  lines.

### Comparison

| Criterion | A `Clock` + `ManualClock` | B `synctest` only | C `Clock`, bring your own |
| --- | --- | --- | --- |
| Simple-path ergonomics | `NewManualClock`, `Advance` | Wrap the test | Write a clock first |
| Advanced power | Exact instants, simulations | Virtualizes your code too | Anything you build |
| Type-system friction | None | None | None |
| Ecosystem fit | `httptest`-style package; k8s `FakeClock` | Standard library | Ad hoc |
| Testability | Deterministic steps | Deterministic, coarse | Depends on your clock |
| Invariant safety | Same timeline for reads and wake-ups | Same | Easy to get wrong |

### Decision

Keep the public `Clock` (`Now`, `AfterFunc`) and ship
`limitfultest.ManualClock` in the core module. Recommend `synctest` with the
default clock for most tests, and `ManualClock` for exact instants and
simulations; the two combine.

### Why

`synctest` makes the default system clock virtual inside a test bubble, and
most tests should use it, because it also fakes timers in the code under
test. It does not cover three cases. A test that asserts state at an exact
instant ("still queued at 999 ms, timed out at 1 s") needs time to move only
when the test says so; in a bubble time jumps to the next timer as soon as
every goroutine blocks. A capacity simulation runs outside `testing.T`,
where there is no bubble. And D-103 makes the clock public so an
application can drive Limitful from its own timeline.

The `Clock` interface covers the last case. `ManualClock` covers the first
two without every team writing the same timer heap; round 1 (finding S22)
showed how subtle that is. It lives in `limitfultest`, mirroring
`net/http/httptest`, so production builds never import it, and its name
matches the Rust and Python test clocks.

### Consequences

- No third-party clock dependency; adapt another clock with a two-method type.
- `ManualClock.Advance` runs due callbacks synchronously; inside a bubble,
  follow it with `synctest.Wait()` to let woken goroutines react.
- Remote coordination time stays authoritative at the backend.
- Round-2 devil's advocate: with `synctest` in the standard library, a second
  time abstraction duplicates the toolchain, and every Go clock interface
  (`clockwork`, `benbjohnson/clock`, k8s) is incompatible with the next. The
  pick holds: D-103 and simulations need a public clock, and two methods is
  the smallest interface any of those libraries can be adapted to.

### What would change this decision

- The owner reversing D-103 and dropping non-test clock use.

## GO-018 How much of Effect translates?

**Status:** Proposed · **Affects:** composition, errors, testing

### Context

The owner's mental model is Effect-TS: typed errors in signatures,
composable policies, scoped resources with guaranteed cleanup, dependencies
supplied from outside and testable time. Payment code needs to show where
failures go, which services it depends on, who closes the gate and when
another attempt runs. Is it worth encoding all of that in a new
computation type?

### Options

#### Option A — encode a typed environment and failure

A `plan[R, T, E]` value describes the computation and is run later.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type result[T any, E error] struct {
	Value   T
	Failure E
	OK      bool
}

type plan[R, T any, E error] func(context.Context, R) result[T, E]

func settlement(post func(context.Context) (string, error)) plan[limitful.Controller, string, error] {
	return func(ctx context.Context, c limitful.Controller) result[string, error] {
		id, err := limitful.Call(ctx, c, post)
		return result[string, error]{Value: id, Failure: err, OK: err == nil}
	}
}
```

- **Pro:** the environment and failure type are visible in the signature.
- **Con:** every ordinary Go call returns `error`, so each boundary needs a
  conversion, and the struct allows contradictory states (`OK` with a failure).
- **Con:** stack traces show the interpreter, not the handler.

#### Option B — functions, errors and lexical ownership

Ordinary functions: `(T, error)`, constructor arguments, `defer` and `context`.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func settle(ctx context.Context, post func(context.Context) (string, error)) (string, error) {
	c, err := limitful.NewRateController(2, limitful.WithMaxQueued(20))
	if err != nil {
		return "", err
	}
	defer c.Close(limitful.Drain)
	return limitful.Retry(ctx, func(a context.Context) (string, error) {
		return limitful.Call(a, c, post)
	}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
}
```

- **Pro:** ordinary tooling, stack traces and `defer` on every return path.
- **Pro:** policies stack in an order you can read top to bottom.
- **Con:** no exhaustive error checking; error sets are documented, not
  enforced.

### Comparison

| Criterion | A typed plan | B plain Go |
| --- | --- | --- |
| Simple-path ergonomics | Build then run | Call it |
| Advanced power | Environment in type | Arguments and options |
| Type-system friction | Conversions everywhere | None |
| Ecosystem fit | Foreign to Go | Idiomatic |
| Testability | Swap environment | Swap arguments, `Clock` |
| Invariant safety | Contradictory states possible | Errors as values |

### Decision

Translate the ideas, not the type. Errors stay values (`*Error`,
`*TaskError`, `*RetryExhaustedError`); dependencies are constructor
arguments; scopes are `defer c.Close(...)`; interruption is `context`;
schedules are functions (`Backoff`); test time is an injected `Clock`.
Reject a result monad, a service registry and a schedule algebra.

### Why

Effect bundles typed errors, dependency injection, resource scopes,
schedules and interruption into one value that a runtime interprets. Go
already has a native answer for each idea, and those answers compose
without an interpreter: errors in the return position checked with
`errors.Is` and `errors.As`, dependencies passed to constructors, cleanup
with `defer`, cancellation with `context.Context`, policies as plain
functions and time behind an interface.

Encoding an environment and a failure type parameter would force a
conversion at every database and HTTP call, hide the real call stack, and
still not deliver exhaustive checking, because Go has no sum types. What
does translate is the discipline: failures are visible and classified,
policies stack in a readable order (`Retry` outside `Call`), resources have
one owner who closes them, and time can be replaced.

### Consequences

- Document error sets explicitly on each page, because `error` alone does
  not enumerate them, and list each function's categories in its doc comment
  when the code exists (round 2): Effect's enumerated failure set is the one
  thing Go loses.

### What would change this decision

- A standard typed-composition protocol becoming widely adopted in Go.

## GO-019 How is an operation named?

**Status:** Proposed (added in round 2) · **Affects:** [controller](controller.md), [observability](observability.md), README

### Context

One budget usually serves several operations: ledger reads and ledger
writes, charges and refunds. The contract gives each wrapped function a
`name` (TypeScript `wrap(task, { name })`, Rust `.name("charge")`, Python
`name="charge"`, C# `Wrap(fn, name)`), and events carry it (TypeScript
`taskName`), so one collector can split a shared budget's numbers by
operation. Round 2 (B2) found Go had no name at all. Go's difficulty is that
`Wrap`'s options are `WrapOption[I]`, generic over the input so a
deduplication key cannot take the wrong type, and Go cannot infer a type
argument from a string.

### Options

#### Option A — a WithName wrap option

`WithName` beside `WithDeduplicateBy`. Because a string says nothing about
`I`, the caller must spell the type argument.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Refund struct {
	OrderID string
	Cents   int
}

// withName models the option: Go cannot infer I from the name.
type withName func(name string) limitful.WrapOption[Refund]

func refunds(c limitful.Controller, name withName, refund func(context.Context, Refund) error) func(context.Context, Refund) error {
	return limitful.WrapDo(c, refund, name("refund")) // real call: limitful.WithName[Refund]("refund")
}
```

- **Pro:** mirrors TypeScript's wrap options and sits beside deduplication.
- **Con:** every call needs an explicit type argument
  (`limitful.WithName[Refund]("refund")`), which reads as noise and breaks
  when the input type changes.
- **Con:** only wrapped functions can be named; a `Do` caller cannot.

#### Option B — a Named view

`limitful.Named(c, "refund")` returns a borrowed view of `c` whose jobs carry
the name. Wrap the view, or call `Do` on it.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type Refund struct {
	OrderID string
	Cents   int
}

func refunds(c limitful.JobController, refund func(context.Context, Refund) error) func(context.Context, Refund) error {
	return limitful.WrapDo(limitful.Named(c, "refund"), refund,
		limitful.WithDeduplicateBy(func(r Refund) string { return r.OrderID }))
}

func exportNightly(ctx context.Context, c limitful.JobController, export func(context.Context) error) error {
	return limitful.Named(c, "nightly-export").Do(ctx, export)
}
```

- **Pro:** no type argument; works for `Do`, `Call`, `CallWith`, `Wrap` and
  `Map` alike, because the view is just another `JobController`.
- **Pro:** the same "borrowed view" shape as `For(input)` on group owners.
- **Con:** the name is not inside the `Wrap` call, so it reads differently
  from the other bindings' `wrap(fn, name)`.

#### Option C — a per-call field

`JobOptions.TaskName`, set on each submission.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

// namedJob models a JobOptions field carrying the operation name.
type namedJob struct {
	limitful.JobOptions
	TaskName string
}

func refundJob(orderID string) namedJob {
	return namedJob{JobOptions: limitful.JobOptions{ID: "refund-" + orderID}, TaskName: "refund"}
}

func refund(ctx context.Context, c limitful.JobController, orderID string, run func(context.Context) error) error {
	job := refundJob(orderID)
	return c.DoWith(ctx, job.JobOptions, run)
}
```

- **Pro:** no new function.
- **Con:** the name is per wrapper in the contract, not per call; every call
  site would repeat it, and a forgotten one splits the metrics.

### Comparison

| Criterion | A `WithName[I]` | B `Named` view | C per-call field |
| --- | --- | --- | --- |
| Simple-path ergonomics | Explicit type argument | One call, no type argument | Repeated at every call |
| Advanced power | Wrapped functions only | Any submission path | Any `DoWith` |
| Type-system friction | High | None | None |
| Ecosystem fit | Mirrors TS options | `slog.Logger.With`, `For(input)` | Request metadata |
| Testability | Same | Same | Same |
| Invariant safety | Name fixed per wrapper | Name fixed per view | Name can drift per call |

### Decision

`limitful.Named(c JobController, name string) JobController`. Every job
submitted through the view carries `name` as `Event.TaskName`; unnamed jobs
have an empty `TaskName`. The view borrows the owner: it shares slots, queue
and shutdown, and has no `Close`.

### Why

The name is a property of an operation that is configured once, which in Go
is a value you build at startup and pass around, exactly like the wrapped
function itself. A view does that without fighting the type system:
`WithName` would need `limitful.WithName[Refund]("refund")` at every use,
because a string argument cannot tell Go what `I` is, and making wrap options
non-generic would give up the compile-time check that a deduplication key
takes the right input type.

The view also names work that is never wrapped (`Named(c, "nightly-export").Do(...)`),
which the round-2 review noted as a gap for `Do` callers. It reuses the
borrowed-view idea Go users already meet in `For(input)`. The event field is
`TaskName`, the TypeScript field name in Go casing (naming contract Rule 2).

### Consequences

- `Event.TaskName` is a bounded, application-chosen label, safe for metrics
  (unlike tenant keys or job IDs).
- Deduplication namespaces stay per wrapper, not per name.

### What would change this decision

- Go gaining inference of type arguments from the assignment context, which
  would make `WithName("refund")` free of the explicit type argument.

## GO-020 How is a dynamic group's policy given?

**Status:** Proposed (owner request, 2026-12-20); the child's bound is now written `MaxQueued(n)` ([D-265](../../decisions.md#d-265-a-go-dynamic-group-states-its-queue-bound-as-maxqueuedn)) · **Affects:** [dynamic group controller](dynamic-group-controller.md), README

### Context

Most services give every tenant the same limit: two reports at once per
tenant. Before this record, the Go constructor took the policy only as a
function of the key, `configureGroup func(K) GroupConfig`. The common case
therefore wrote a function that ignores its argument, beside a selector that
often returns its own. The function exists for the rarer case that
[D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)
protects, where a bulk contract gets a start rate and everyone else a
concurrency limit, and the common case paid for it.

The owner asked for a shorter first use. This record changes only how the
policy is passed. Whether the idle TTL, the key cap and a child's
`WithMaxQueued` get defaults is a shared question
([D-121](../../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)
and the owner decision in [GO-004](#go-004-how-are-settings-validated)) and
is out of scope. Behavior does not change: one policy for every key is a
per-key function that returns a constant, so the difference is surface,
which each binding chooses for itself.

### Options

#### Option A — a function only (before this record)

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// newDynamic models the single constructor Option A keeps: a policy is
// always a function of the key.
type newDynamic func(groupBy func(string) string, configureGroup func(string) limitful.GroupConfig,
	idleTimeToLive time.Duration, maxActiveGroups int, options ...limitful.DynamicOption) (*limitful.DynamicGroupController[string, string], error)

func tenants(newController newDynamic) (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	every := func(string) limitful.GroupConfig { // ignores the key it is given
		return limitful.ConcurrencyGroup(2, limitful.MaxQueued(20))
	}
	return newController(key, every, time.Minute, 100)
}
```

- **Pro:** one constructor, and per-key policy needs no change.
- **Con:** the common case writes a function that ignores its key.
- **Con:** the policy is validated only when a key's child is created, so a
  missing `WithMaxQueued` that fails for every key surfaces at the first
  submission instead of in `New`.

#### Option B — one policy value plus a WithGroupOverride option

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// withGroupOverride models the option. DynamicOption is shared with
// WithGlobalConcurrency, WithObserver and WithClock and does not carry K,
// so nothing ties the override's key type to the controller's.
type withGroupOverride[K comparable] func(override func(K) (limitful.GroupConfig, bool)) limitful.DynamicOption

func tenants(override withGroupOverride[int]) (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	// Compiles, although the keys are strings: only New could reject it.
	return limitful.NewDynamicGroupController(key,
		limitful.ConcurrencyGroup(3, limitful.MaxQueued(30)), time.Minute, 100,
		override(func(tenant int) (limitful.GroupConfig, bool) {
			if tenant != 42 {
				return limitful.GroupConfig{}, false // keep the policy above
			}
			return limitful.ConcurrencyGroup(10, limitful.MaxQueued(100)), true
		}))
}
```

- **Pro:** the simple path passes a value, and exceptions are added without
  changing the constructor.
- **Con:** the override's key type is checked only when `New` runs, which
  breaks GO-004's promise that a misplaced option does not compile. A generic
  option interface does not help: an interface that ties an option to `K` can
  only be implemented by generic option types, and Go cannot infer `K` for
  `WithGlobalConcurrency(24)`, so every option would need `[string]`.
  [GO-019](#go-019-how-is-an-operation-named) rejected a generic wrap option
  for the same reason.
- **Con:** one tenant's policy is split across two places, the default and
  the override.

#### Option C — two constructors

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// Every tenant: two at once, 20 queued.
func tenants() (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	return limitful.NewDynamicGroupController(key,
		limitful.ConcurrencyGroup(2, limitful.MaxQueued(20)), time.Minute, 100)
}

// The policy depends on the tenant: same selector, bounds and options.
func plans(vip func(string) bool) (*limitful.DynamicGroupController[string, string], error) {
	key := func(id string) string { return id }
	return limitful.NewDynamicGroupControllerFunc(key, func(tenant string) limitful.GroupConfig {
		if vip(tenant) {
			return limitful.ConcurrencyGroup(10, limitful.MaxQueued(100))
		}
		return limitful.ConcurrencyGroup(2, limitful.MaxQueued(20))
	}, time.Minute, 100)
}
```

- **Pro:** the common case passes one value, and `New` validates it, so a
  missing `WithMaxQueued` fails at startup.
- **Pro:** both forms are checked at compile time, and the option set gains
  nothing.
- **Pro:** this is the standard library's convention for the same operation
  with a function you supply: `strings.IndexFunc`, `slices.SortFunc`,
  `http.HandleFunc`. Moving to per-key policy renames the call and turns the
  value into a function; the selector, bounds, options and submission stay.
- **Con:** two exported constructors for one type.

#### Option D — one generic constructor over a value or a function

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// groupPolicy models the constraint: a value, or a function of the key.
type groupPolicy[K comparable] interface {
	limitful.GroupConfig | func(K) limitful.GroupConfig
}

// newDynamic models the single generic constructor; only its signature matters.
func newDynamic[I any, K comparable, P groupPolicy[K]](groupBy func(I) K, policy P, idleTimeToLive time.Duration, maxActiveGroups int) {
}

func build(vip func(string) bool) {
	key := func(id string) string { return id }
	newDynamic(key, limitful.ConcurrencyGroup(2, limitful.MaxQueued(20)), time.Minute, 100)
	newDynamic(key, func(tenant string) limitful.GroupConfig {
		if vip(tenant) {
			return limitful.ConcurrencyGroup(10, limitful.MaxQueued(100))
		}
		return limitful.ConcurrencyGroup(2, limitful.MaxQueued(20))
	}, time.Minute, 100)
}
```

- **Pro:** one constructor name, and both forms are checked at compile time.
- **Con:** a third type parameter in godoc for a choice most callers never
  make, behind a constraint a newcomer has to decode.
- **Con:** a function with the wrong key type is reported as `P` failing
  `groupPolicy[K]` rather than as the mismatch itself, and the implementation
  needs a type switch on `any(policy)`.

### Comparison

| Criterion | A function only | B value plus override | C two constructors | D generic policy |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | A function that ignores its key | One value | One value | One value |
| Advanced power | Per-key policy | A default plus exceptions | Per-key policy | Per-key policy |
| Type-system friction | None | Override key type unchecked until `New` | None | Third type parameter, indirect errors |
| Ecosystem fit | Plain | Functional options | The standard library's `XFunc` pairs | Unusual |
| Testability | Every branch needs a submission | The default is checked by `New` | The value is checked by `New`; each function branch needs a submission | Same as C |
| Invariant safety | Same behavior | Same behavior | Same behavior | Same behavior |

### Decision

`NewDynamicGroupController(groupBy func(I) K, group GroupConfig, idleTimeToLive time.Duration, maxActiveGroups int, options ...DynamicOption)`
gives every key `group`. `New` validates it and returns `ErrInvalidConfig`
naming the missing or invalid setting.

`NewDynamicGroupControllerFunc` has the same signature with
`configureGroup func(K) GroupConfig` in place of `group`. It validates each
result when that key's child is created, as before: an invalid result fails
that submission with `ErrGroupResolutionFailed` wrapping `ErrInvalidConfig`.

Both return `*DynamicGroupController[I, K]`, take the same options and behave
identically. `NewDynamicGroupController(key, g, …)` equals
`NewDynamicGroupControllerFunc(key, func(K) GroupConfig { return g }, …)`,
except that `g` is validated earlier.

### Why

The common case should not pay for the rare one, and only Option C gives it a
plain value while keeping both forms checked at compile time. The pair reads
as Go because the standard library uses the same pattern, and it follows two
earlier Go records: [GO-013](#go-013-is-weighted-batching-just-an-option)
chose a distinct constructor over an option, and GO-019 avoided an option
whose type argument Go cannot infer. Validating a known policy in `New` also
follows the contract's rule to validate configuration at construction.

### Consequences

- The simple path is four positional values: selector, policy, idle TTL
  and key cap, with the child's queue bound inside the policy
  ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)). The TTL
  and key cap stay positional, because D-121 gives them no default and a
  required setting must be checked by the compiler.
- An invalid shared policy fails in `New`, not at the first submission;
  per-key functions keep the old timing.
- No neutral document changes, and other bindings keep their own shapes.

### What would change this decision

- Go gaining inference of type arguments from the assignment context, which
  would let a key-typed `WithGroupOverride` sit in the shared option list with
  a compile-time check (the same trigger GO-019 names).
- Evidence that most callers vary policy per key, which would make the value
  form the extra concept rather than the function.
