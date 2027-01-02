# Go v1 DX review

Independent developer-experience review of `docs/go/v1`. Each round appends
a section; earlier rounds are never deleted. The harness lives in
[`_dx-harness/`](_dx-harness/README.md).

Author's note: the tester's suggestions below are alternatives, not the
final contract. Their code has been placed in standalone compilation units
so that the same checks apply to this review. See the response for dispositions.

> **The API has changed since these rounds.** They are kept as written. Later
> owner decisions made work run on its own goroutine, gave retry its defaults
> and replaced `Group` literals, bare group bounds and `WithOverclock`; see
> [later owner decisions](decisions.md#later-owner-decisions).

## Round 1 — 2026-12-19, tester model Claude (Anthropic; exact model ID not exposed)

Harness: `docs/go/v1/_dx-harness/check.sh` -> checked=143 passed=143 failed=0 skipped=0

- Toolchain go1.27.5 (`GOTOOLCHAIN=go1.27.5`). Every raw block is gofmt-clean
  according to that GOROOT's `gofmt -l`, and every block passes `go vet`.
  `channels.md` `Example_queue` was also run, and its `// Output:` matches.
- Floor pass with the real **go1.26.12** toolchain, which checks both the
  1.26 language and the 1.26 standard library: only `decisions.md` GO-009
  option C needs 1.27 (`method must have no type parameters`). That block is
  labeled as 1.27-only. `new(expr)`, `errors.AsType`, `sync.WaitGroup.Go`,
  `t.Context` and `testing/synctest` all exist in 1.26.
- Real external APIs, not stubs: go-redis v9.24.1, grpc v1.86.0,
  conc v0.3.0, x/sync v0.25.0, client_golang v1.25.0 and otel metric/trace
  v1.48.0. All usages type-check. One example is semantically broken against
  the real go-redis client (B2).
- The harness self-test proves that it rejects a gofmt failure, a type error
  and a wrong `// Output:`, and that it skips a marked fragment. staticcheck
  2026.2.2 with all checks finds only ST1000 and U1000, which is expected for
  snippets. Every relative link and anchor resolves.
- Caveat: 143/143 means only that the docs agree with **this stub**. Where the
  docs are silent, the stub had to choose: one `Snapshot` union, unnamed
  option interfaces and non-generic accumulator options. Those gaps are
  findings S6 and S9.

### Blocking (must fix before v1)

- [B1] async-accumulator.md § Recipes › Match reordered results — The batch
  function builds outcomes by ranging over the `users` map, so it returns
  results only for users the directory found. § Errors and outcomes says "An
  unexpected length or missing key fails the **whole** batch by default". One
  unknown email therefore fails every caller in that batch with
  `ErrContractViolation`. This contradicts the recipe's own text: "Set `Key`
  on failed rows too". Fix: range over the inputs and emit a keyed failure
  for each miss. Also say what happens when two queued callers submit the
  same email, because duplicate keys are Undecided.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func results(emails []string, users map[string]int, errUnknownUser error) ([]limitful.Outcome[int], error) {
	out := make([]limitful.Outcome[int], 0, len(emails))
	for _, email := range emails {
		if id, ok := users[email]; ok {
			out = append(out, limitful.Outcome[int]{Key: email, Value: id})
		} else {
			out = append(out, limitful.Outcome[int]{Key: email, Err: errUnknownUser})
		}
	}
	return out, nil
}
```

- [B2] redis-synchronization.md § Testing — The test cannot pass with the real
  client. go-redis v9.24.1 dials in a background pool goroutine
  (`internal/pool.(*ConnPool).queuedNewConn`), using a context derived from
  `context.Background()`. The documented dialer waits up to 3 s, and the
  default `DialTimeout` is 5 s with retries. That goroutine is still blocked
  when the test body returns at 2 s of virtual time, so `synctest.Test`
  panics with `deadlock: main bubble goroutine has exited but blocked
  goroutines remain`. This failed in 6 of 6 runs with the documented client
  and dialer. In the reproduction, a `Ping` with a 1 s timeout stands in for
  the stubbed healthcheck. go-redis documents the same behavior on
  `Options.DialTimeout`: "the background dial sequence can continue after
  that deadline". The page's sentence "A blocked dial observes the backend
  context" is therefore false for this client. Fix: use a dialer that fails
  immediately. It passed 6 of 6 runs. Then drop that sentence.

```go
package examples

import (
	"context"
	"errors"
	"net"

	"github.com/redis/go-redis/v9"
)

var offline = redis.Options{
	Dialer: func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("redis offline")
	},
}
```

- [B3] controller.md § Common options and defaults; README § Two users,
  rate-controller.md, async-accumulator.md — `max_waiting` is a fixed name
  in naming-contract Rule 2 and Rule 2's overflow policy wording, but it has
  no Go spelling. Instead it is an anonymous variadic in
  `WithOverflow(Overflow, ...int)`. `WithOverflow(limitful.Wait)`,
  `WithOverflow(limitful.Reject, 5)` and `WithOverflow(limitful.Wait, 1, 2)`
  all compile, and each is invalid or meaningless at run time. A variadic
  used as an optional single argument is not Go style either. Fix: add
  `limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(16)`, and
  make New reject `Wait` without `WithMaxWaiting`. Alternatively, make
  `Overflow` a value type: `WithOverflow(limitful.WaitAtMost(16))`.
- [B4] dynamic-group-controller.md § Recipes / § Options and defaults vs
  grouped-rate-controller.md § Options and defaults — One package has two
  names for the same hard ceiling across groups: `WithGlobalConcurrency` on
  grouped and `WithGlobalCeiling` on dynamic. A third spelling is
  `SynchronizationClaim.GlobalCeiling` in synchronization-provider.md. The
  TypeScript docs use `globalConcurrency` for both, and Rule 2 takes option
  names from TypeScript. While writing newcomer program 3, I typed
  `WithGlobalConcurrency` first. Fix: use one exported
  `WithGlobalConcurrency(int)` that both constructors accept, rename the
  claim field to `GlobalConcurrency`, and note in the DR that the neutral
  draft also says `globalCeiling`.

### Should fix

- [S1] README § Two users, one surface; controller.md § Per-call settings —
  The advanced path does **not** compose with the simple code. `markPaid`
  takes `limitful.Controller`, and that interface has only `Do`, so the
  function cannot later add a `JobOptions.Deadline` or `Priority` without
  changing its parameter to a concrete pointer. `Call` and `Wrap` have no
  `JobOptions` variant either. In newcomer program 1, the only way to send
  a start deadline was `DoWith` with a captured result variable. Fix:

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

type JobController interface {
	limitful.Controller
	DoWith(ctx context.Context, job limitful.JobOptions, fn func(context.Context) error) error
}

func CallWith[T any](ctx context.Context, c JobController, job limitful.JobOptions, fn func(context.Context) (T, error)) (T, error) {
	var value T
	err := c.DoWith(ctx, job, func(work context.Context) error {
		var err error
		value, err = fn(work)
		return err
	})
	if err != nil {
		var zero T
		return zero, err
	}
	return value, nil
}
```

- [S2] integrations.md § HTTP server: avoid writing twice, § gRPC unary
  interceptors, § HTTP client — The detached work context has the right
  default for a job (GO-007). In protocol adapters it silently removes
  behavior that Go code relies on:
  - Handlers no longer see the client disconnect.
  - The client interceptor calls `invoke(work, …)` without a deadline, so
    grpc sends no `grpc-timeout` and the server runs unbounded.
  - Server handlers lose deadline propagation to downstream calls.
  - `http.Client.Timeout` no longer bounds `RoundTrip` until the execution
    timeout fires.

  The page notes this for HTTP clients only. Fix: open each adapter with one
  explicit rule. Either require `WithExecutionTimeout` on gates used by
  adapters, or propagate the caller's **deadline** without its cancellation
  and record the choice in a DR.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
	"google.golang.org/grpc"
)

func propagate(c limitful.Controller) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return c.Do(ctx, func(work context.Context) error {
			if dl, ok := ctx.Deadline(); ok {
				var cancel context.CancelFunc
				work, cancel = context.WithDeadline(work, dl)
				defer cancel()
			}
			return invoke(work, method, req, reply, cc, opts...)
		})
	}
}
```

- [S3] retry-decorator.md § Recipes › Defer delivery to an owned queue — "use
  a service context that survives the HTTP handler" for `Submit(ctx, fn)`
  means retaining a context for later attempts. That is the
  context-in-struct anti-pattern, and handler code has no service context to
  hand over. Fix: let `Submit`'s context bound **acceptance** only. Run
  attempts under the queue's own lifetime, with
  `context.WithoutCancel(ctx)` values, the way `Do` already does. Then show
  `q.Submit(r.Context(), send)` from a handler.
- [S4] async-accumulator.md § Composition — "Pass a rate or throughput gate
  with `WithController`" is followed by "wrap each gated attempt in Retry
  inside the batch function **instead of** adding a second outer gate".
  These two sentences contradict each other. A reader who does both runs
  `Retry` inside the batch function while `WithController` holds the slot,
  so the slot is held during backoff. That is an invariant violation. Fix:
  show code that drops `WithController` when retrying.

<!-- dx: fragment -->
```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func store(gate limitful.Controller, insert func(context.Context, []string) error) (*limitful.AsyncAccumulator[string, struct{}], error) {
	batch := func(ctx context.Context, rows []string) ([]limitful.Outcome[struct{}], error) {
		_, err := limitful.Retry(ctx, func(a context.Context) (struct{}, error) {
			return struct{}{}, gate.Do(a, func(work context.Context) error { return insert(work, rows) })
		}, limitful.WithAttempts(3), limitful.WithDelay(time.Second))
		if err != nil {
			return nil, err
		}
		return make([]limitful.Outcome[struct{}], len(rows)), nil
	}
	return limitful.NewAsyncAccumulator(batch, limitful.WithMaxBatchSize(100))
}
```

- [S5] async-accumulator.md § Recipes › Bound producers and join before
  closing — `importRows` receives `a` and calls `defer a.Close(limitful.Drain)`,
  justified by "This function takes ownership of `a`". README § Runtime and
  conventions says "The creator closes; borrowers never do." Fix: construct
  the accumulator inside `importRows`, passing the batch function in, or
  remove the `Close` and let the caller own it.
- [S6] observability.md § intro; synchronization-provider.md § How it behaves
  (the method table) — One `Snapshot` type serves rate, throughput, grouped,
  dynamic, workers, both accumulators, the deferred queue, `WithSample`, and
  providers and healthchecks (`Degraded`, `LocalShare`). It must carry about
  25 fields. Fields an owner does not fill read as real zeros: a
  `RateController` reports `Degraded == false`. No page lists the whole
  struct. Fix: use per-owner types such as `RateSnapshot`, `WorkerSnapshot`,
  `BatchSnapshot` and `ProviderSnapshot`. If one type stays, add a
  field-by-owner table to observability.md and record the choice in a DR.
- [S7] README, controller.md, retry-decorator.md, parallel-workers.md,
  adaptive-capacity-policy.md, observability.md — About 50 unprefixed
  constants from about 10 enums share one namespace:
  - `limitful.Wait`, `None`, `Full`
  - `Failed`, `Sample`, `Ignore`, `Success`, `Throttled`
  - `Queued`, `Deferred`, `Immediate`, `Strict`, `Flexible`, `Computed`

  The names are ambiguous at call sites (`WithRetryPriority(limitful.None)`).
  They also sit next to fields of the same name. For example, `s.Throttled`
  (a count) beside `limitful.Throttled` (a class), and `limitful.Queued`
  (a stage) beside `Snapshot().Queued` (a count). They read like ported
  TypeScript string unions. The Go convention is type-prefixed names, as in
  `slog.LevelInfo`, `http.MethodGet` and `tls.VersionTLS13`. Fix:
  `OverflowWait`, `RetryPriorityNone`, `EventFailed`, `StageQueued`,
  `OutcomeThrottled`, `StartupDeferred`. Contract names such as `Drain` and
  `CancelPending` may keep their stems as `ShutdownDrain`. Record the rule
  in a DR.
- [S8] dynamic-group-controller.md § Recipes › Choose the policy by contract,
  § Options and defaults — `GroupConfig{Limit, Per *time.Duration, Strategy,
  Options []ControllerOption, ThroughputOptions []ThroughputOption}` ports
  TypeScript's `per: null`. A nil pointer selects the kind, `Strategy` is
  "required only with `Per`", and nothing stops a rate child from receiving
  `ThroughputOptions`. Rate-only options such as `WithSample` cannot reach a
  rate child at all. A Go developer expects constructors:

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type builders interface {
	ConcurrencyGroup(limit int, options ...limitful.RateOption) limitful.GroupConfig
	ThroughputGroup(limit int, per time.Duration, strategy limitful.ThroughputStrategy, options ...limitful.ThroughputOption) limitful.GroupConfig
}
```

- [S9] Every Options and defaults table except rate and throughput — The docs
  name only `RateOption`, `ThroughputOption` and `ControllerOption`. The
  option types are unnamed for grouped, dynamic, workers, accumulators,
  retry, the deferred queue, probes, the probe factory and the `lfredis`
  constructors. Without those names a user cannot build a `[]Option` slice
  to share settings. Newcomer program 2 hit this. Separately,
  `WithInputKey(func(I) string)` and `WithCompensate(func(ctx,
  Compensation[I,O]) error)` are generic, but `WithMaxBatchSize(100)` must
  not be. The accumulator option interface therefore cannot mention I and O.
  A `WithInputKey(func(int) string)` on an `AsyncAccumulator[string, …]`
  would compile and fail only at New, which contradicts GO-004's
  compile-time claim. Fix: name every option interface in its table. Make
  keyed correlation and compensation type-safe, either with a constructor
  variant or with a documented `AccumulatorOption[I, O]` and the
  instantiation users must write.
- [S10] controller.md § Who stops what?, probe.md, parallel-workers.md,
  observability.md § OpenTelemetry — The API has three `Close` shapes:
  - `Close(ShutdownMode)` for controllers, accumulators and the deferred queue
  - `Close()` for workers, probes, the factory, providers and healthchecks
  - `Close() error` for `lfotel.Observer`

  None of them is an `io.Closer` except the OpenTelemetry observer, and
  `errors.Join(err, x.Close())` works only there. Fix: state one rule in
  GO-008 and make the OpenTelemetry adapter follow it. Consider
  `Close() error` for the no-mode resources.
- [S11] decisions.md GO-008 (disagree in part); channels.md § Completion is
  a broadcast — "First mode wins" blocks the standard escalation from Drain
  under a grace period to CancelPending. `http.Server` supports the same
  pattern with `Shutdown(ctx)` followed by `Close()`. Fix: allow upgrading
  Drain to CancelPending and show the SIGTERM recipe.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func escalate(c *limitful.RateController) {
	go c.Close(limitful.Drain)
	select {
	case <-c.Done():
	case <-time.After(25 * time.Second):
		c.Close(limitful.CancelPending) // Proposed escalation, not the first-mode-wins contract.
		<-c.Done()
	}
}
```

- [S12] controller.md § Common options and defaults ("invalid or repeated
  settings"); decisions.md GO-004 Consequences (disagree) — Rejecting
  repeated options breaks the common Go pattern of layering an override on
  shared options:

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func override(serviceDefaults []limitful.RateOption) (*limitful.RateController, error) {
	return limitful.NewRateController(8, append(serviceDefaults, limitful.WithMaxQueued(64))...)
}
```

  Last-wins is the norm in grpc, zap and otel. Fix: document last-wins, and
  reject only contradictory pairs such as `WithDelay` with `WithBackoff`.
  Otherwise justify the rejection in the DR.
- [S13] Every utility page § Composition — All 12 Composition sections are
  prose only. The orders that matter most have no code:
  - throughput → rate nesting
  - `Retry` around `c.For(k).Do`
  - Probe → `WithSafety`
  - accumulator plus gate plus retry (see S4)
  - a worker around `c.Do`

  Fix: add one compiled block per Composition section.
- [S14] README § install (`go/grpc`, `go/prometheus`); integrations.md § gRPC
  unary interceptors ("The optional go/grpc module packages…");
  observability.md § Prometheus ("can expose a `Collector`") — Two modules
  are advertised with no exported names. Fix: document their constructors,
  for example `lfgrpc.UnaryServerInterceptor(c)` and
  `lfprom.NewCollector(c, name)`, or remove them from the install list.
- [S15] retry-decorator.md § How it behaves, § Cancellation and deadlines —
  Go has no single cancellation type, and the page does not define what
  "never cancellation" means. Is it only `ctx.Err()` of the `Retry` context,
  or any error matching `context.Canceled`, `context.DeadlineExceeded` or
  `limitful.ErrCancelled`? An HTTP client timeout wraps
  `DeadlineExceeded` and would never be retried under the second reading.
  The page also does not say whether the default predicate retries
  `ErrQueueFull`, `ErrClosed` or an execution `ErrTimedOut`. Fix: add a
  "retried by default?" table covering each category.
- [S16] observability.md § Channel or callback?; decisions.md GO-010 —
  "Full channels apply backpressure" does not say **which goroutine
  blocks**. If it is the caller running `Do`, one forgotten subscriber
  stalls every job: a liveness hazard that Go developers do not expect from
  telemetry. Fix: name the blocked goroutine, and show `Stop` tied to the
  collector's context. Consider bounded lossy delivery for non-terminal
  kinds, which GO-010 already lists under "What would change this decision".
- [S17] redis-synchronization.md § Recipes › Bound startup during an outage,
  § Options and defaults — `WithOutageDefaultLimit` names the TypeScript
  `outage.startupLocalShare` concept. Go itself calls it a share elsewhere
  (`Snapshot().LocalShare`). Fix: rename it to `WithStartupLocalShare`.
- [S18] adaptive-capacity-policy.md § How it behaves — `Observation` shows
  only `Nominal` and `Throttled`. The preset depends on "utilization,
  throughput and real demand", but a custom policy cannot read them because
  no field list exists. Fix: list every `Observation` field with its unit.
- [S19] README § 60-second quick start; controller.md § Common options and
  defaults — `NewRateController(8)` relies on a `WithMaxQueued` default that
  is "Undecided". Neither page states the invariant that the queue is always
  finite and never unbounded by default. Fix: add one sentence. The default
  is finite and its exact value is Undecided. Zero and negative values are
  invalid. Unbounded waiting exists only through an explicit
  `WithOverflow(Unbounded)`.
- [S20] controller.md § One job, a value or a reusable function;
  retry-decorator.md § Back off without holding a slot — `Wrap` and `Retry`
  accept only value-returning functions. `func(ctx, I) error` and
  `func(ctx) error` are the most common Go shapes, and they need
  `struct{}{}` adapters, as the `syncIndex` recipe shows. Fix: add
  `WrapDo[I any](c Controller, fn func(context.Context, I) error)
  func(context.Context, I) error` and `RetryDo(ctx, fn func(context.Context)
  error, ...RetryOption) error`, or show the adapter on the README.
- [S21] parallel-workers.md § Recipes › Share a vendor gate — The work
  function paces with `<-time.After(time.Second)`. That ignores `ctx` and
  delays stop by up to a second, and it hand-rolls pacing in a library that
  ships `ThroughputController`. Fix: pass a throughput gate.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func pages(paced *limitful.ThroughputController, syncPage func(context.Context) error) (*limitful.ParallelWorkers, error) {
	return limitful.NewParallelWorkers(func(ctx context.Context) error { return paced.Do(ctx, syncPage) }, 3)
}
```
  As a minimum, use `select { case <-time.After(d): case <-ctx.Done(): return ctx.Err() }`.
- [S22] testing.md § Own the time source; decisions.md GO-017 — `Clock` is
  public API "for simulation". The only implementation the docs show,
  `shiftedClock`, is the wall clock with an offset. No page shows a manually
  advanced clock driving a controller outside `synctest`. Fix: add a
  roughly 25-line `manualClock` with `Advance(d)` that fires due
  `AfterFunc` callbacks, or ship `limitfultest.NewManualClock()`.

### Nice to have

- [N1] observability.md § Raw fields and slog — `Event.At` is spelled
  `occurredAt` in TypeScript (Rule 2). TypeScript events also carry
  `controllerId`. Go has no equivalent, so one observer shared across
  controllers, as in the OpenTelemetry recipe, cannot tell them apart. Add
  `OccurredAt` and a `Controller string` set by a `WithName` option.
- [N2] observability.md § Raw fields and slog — The examples log
  `"kind", e.Kind` and `"stage", e.Stage`, but no page says that
  `EventKind`, `OutcomeClass` and the other enums implement `String()`.
  Program 3 needed a hand-written label map. Document `String()`, and
  consider `func (Event) LogValue() slog.Value`.
- [N3] retry-decorator.md § Options and defaults — There is no exponential
  or jitter helper (TypeScript has `exponentialBackoff`), and the page does
  not say whether `WithRandom` feeds jitter or only `Probabilistic`. Add
  `limitful.ExponentialBackoff(base, max time.Duration) func(Attempt)
  time.Duration`, which would use `WithRandom`.
- [N4] weighted-async-accumulator.md § Testing — `time.Now() != start`
  compares `time.Time` with `!=`, which the `time` package advises against.
  Use `time.Since(start) != 0`.
- [N5] parallel-workers.md § Testing — `close(started)` panics if the
  implementation invokes `work` a second time before it notices the stop.
  Use a buffered send or `sync.Once` so the test fails with a message
  instead of a panic.
- [N6] README § Proposed installation — The import path ends in `/go` while
  the package is `limitful`. Readers and tools must already know the name.
  Either write the import with an explicit
  `limitful "github.com/MatanelGordon/Limitful/go"` name in the examples, or
  add one line explaining why ADR-0003 accepts the mismatch.
- [N7] async-accumulator.md (`WithInputKey`, `Outcome.Key`); controller.md
  (`WithDeduplicateBy`) — Keys must be `string`, while dynamic groups accept
  `K comparable`. Integer IDs need `fmt.Sprint` or `strconv` round trips.
  Consider `K comparable`.
- [N8] integrations.md § HTTP client / § HTTP server — Both adapters are
  standard-library only, about 40 careful lines each, and easy to copy
  wrong. Ship them in a dependency-free subpackage such as
  `limitful/httplimit`.
- [N9] integrations.md § errgroup — The derived context is named `group`
  (`g, group := errgroup.WithContext(ctx)`). Go readers expect `ctx` or
  `gctx`, and `group.Err()` reads like a group method.
- [N10] decisions.md — There are no DRs for API-wide choices the reviewer
  had to infer: enum constant naming (S7), the `Snapshot`/`Event` shape
  (S6), option interface naming and generic options (S9), `Close` shapes
  (S10) and repeated options (S12).
- [N11] grouped-rate-controller.md § Options and defaults — `Group.Options`
  is `[]RateOption`, so `WithSynchronization`, `WithClock` and
  `WithObserver` compile there. The same table says coordination belongs to
  the owner, so these are rejected only at run time. Use a narrower
  `GroupOption`.
- [N12] README § Names across bindings — TypeScript `Outcome` maps to Go
  `(T, error)`, yet Go reuses `Outcome[O]` for one batch row. Mention the
  difference in the table, or rename the row type to `BatchResult[O]`.
- [N13] integrations.md § HTTP server: avoid writing twice — Re-panicking
  with `http.ErrAbortHandler` discards `PanicError.Stack`, and the `Warn`
  log prints only `Error()`. Log `"stack", string(p.Stack)` first.
- [N14] async-accumulator.md § How it behaves — A single consumer goroutine,
  such as a Kafka partition loop, cannot fill a batch because `Submit`
  blocks. Add a short recipe with a bounded set of submitter goroutines fed
  from the consumer.

### Newcomer friction log

Programs: `_dx-harness/newcomer/{flakyhttp,batchinsert,tenants}`. All three
compile, are gofmt-clean and pass vet against the stub.

1. **Flaky HTTP API** (8 in flight, retry, per-request deadline)
   - Defaults for the queue, execution timeout, attempts and delay are all
     "Undecided", so I had to guess every value. No page gives sizing
     guidance.
   - The per-request deadline was the hardest part. `work` drops the caller
     deadline, so the HTTP call ignores it. I re-attached it with
     `context.WithDeadline(work, dl)` inside the callback. The docs neither
     show nor forbid this, and controller.md says to "Use `work`" (S2).
   - I could not turn the caller deadline into `JobOptions.Deadline`
     because `Call` has no options variant (S1).
   - I could not tell whether the default predicate retries `ErrQueueFull`
     or an execution `ErrTimedOut`, or whether a `TaskError` wrapping
     `context.DeadlineExceeded` counts as "cancellation" (S15).
   - I wrote exponential backoff with jitter by hand. I could not tell what
     `WithRandom` is for (N3).
   - Retry-After works well: `Attempt.Err` and `errors.AsType` let the
     backoff read my status error.
2. **Batched inserts** (many producers, bounded queue, shutdown)
   - `WithMaxConcurrentBatches` and `WithController` both bound parallel
     batches. The page never says which one to use.
   - The accumulator option type is unnamed, so I could not keep the
     options in a reusable slice (S9).
   - Graceful stop is a trap. Cancelling the producers' context, which is
     the natural SIGTERM path, removes their queued rows ("Before start,
     remove the item"). README says "stop producers first", but no recipe
     shows a signal-driven drain that keeps accepted rows.
   - It is unclear whether a pre-admission timeout under
     `WithOverflow(Wait, n)` returns `ErrTimedOut(PreAdmission)` or
     `ErrWaitingRoomFull`.
   - Positional mode makes me responsible for `RETURNING` order. Generated
     IDs have no natural string key for `WithInputKey`.
   - I called `<-store.Done()` after `Close(Drain)` before reading in
     GO-008 that it is redundant. controller.md could say so where `Done`
     is introduced.
3. **Per-tenant throttling** (dynamic groups plus a Prometheus hook)
   - I typed `WithGlobalConcurrency` first by analogy with the grouped page
     (B4).
   - `Per: new(time.Minute)` as a discriminator feels like TypeScript (S8).
   - A tenant plan with both "4 at once" and "600/min" needs two dynamic
     controllers whose admissions "do not acquire atomically". No recipe
     covers this common case.
   - No `String()` is documented for `EventKind`, so I built my own
     label map, which must track every kind on every page (N2).
   - The docs never say how a non-string key `K` becomes `Event.Group`.
   - The middleware's `work` context hides client disconnects, so a slow
     handler keeps its tenant slot after the client leaves (S2).
   - Rate-only options cannot reach a dynamic rate child (S8).
   - The error-to-status mapping works well: `ErrGroupCapacityReached` →
     503 and queue pressure → 429 come straight from the page.

### What already works well (keep it)

- The **simple path holds.** After reading only the README, a newcomer
  limits one function in four statements: `NewRateController`, check `err`,
  `defer Close(Drain)`, `Do`. The advanced constructor can be handed to the
  same `markPaid` without editing it, though per-call options still cannot
  reach it (S1).
- `Controller` is a one-method interface with
  `Do(ctx, func(ctx) error) error`. It is the right Go shape for middleware,
  fakes and adapters. `Call` and `Wrap` preserve the user's own signature
  through inference.
- The error design is idiomatic. `(T, error)` combines with
  `*Error{Kind, Stage}`, `*TaskError` and `*RetryError` with
  `Unwrap() []error` and `Last()`. The "classify the direct result before
  wrapping" guidance is a genuinely useful subtlety.
- Retry wraps the gate on every page, so no slot is held during backoff, and
  the docs say so consistently.
- Every utility page has a `testing/synctest` test. All of them are
  deterministic in shape and none sleep on the wall clock.
- `channels.md` is excellent. The runnable counterexample (verified) shows
  why a buffered channel is not a removable queue, and the `iter.Seq2` and
  bounded fan-out recipes are idiomatic.
- The integration recipes show real care: the RoundTripper closes a rejected
  request body and buffers inside the gate, the middleware never writes
  twice, and gRPC preserves task status.
- Every utility page has the same structure: quick start, recipes, a
  defaults table that links Undecided values to the neutral source, an
  error example, cancellation, observability and testing.
- decisions.md gives every option in all 18 DRs a compiling example (45/45),
  with a comparison table, a reasoned pick and "what would change this
  decision". GO-009 is correct: the 1.26 toolchain rejects the generic
  method, as the harness confirmed.
- The README gives a precise Go floor (1.26) and justifies it. Every
  feature used is verified available on go1.26.12.

### Author response

The first count above is the independent run. The revised harness also
extracts this review, checks raw files with the selected toolchain's
`gofmt -l` and vets the three updated newcomer programs. The only 1.27-only
example is the explicitly rejected method alternative in GO-009.

| ID | Disposition |
| --- | --- |
| B1 | fixed — keyed results iterate requested addresses, including individual misses. Use positional mode for duplicates while their semantics remain open. |
| B2 | fixed — Redis test now fails the dial immediately; no background dial waits on a request deadline. |
| B3 | fixed — `WithMaxWaiting` is separate from `WithOverflow(Wait)`; invalid combinations fail construction. |
| B4 | fixed — both owners and claims use `GlobalConcurrency` (GO-004). |
| S1 | fixed — `JobController` adds `DoWith`; `CallWith` carries metadata without changing the result type. The simple gate stays one method. |
| S2 | fixed — explicit execution bounds are required throughout the protocol recipes. GO-007 explains why request cancellation and deadline are not forwarded. |
| S3 | fixed — deferred submission context bounds acceptance only. The HTTP example captures an ID, not a request. |
| S4 | fixed — the batch retry example omits `WithController` and acquires inside each attempt. |
| S5 | fixed — the import function borrows the accumulator and joins submitters; the creator closes. |
| S6 | fixed — owner-specific snapshot types, field table and matching stub. |
| S7 | not fixed — retain contract spellings, including `Wait`, `Drain` and `Queued`. GO-010 documents typed constant families rather than a second prefix convention. |
| S8 | fixed — `ConcurrencyGroup` and `ThroughputGroup` take the appropriate typed options and encode period absence or presence. |
| S9 | fixed — named variadic interfaces in options tables, with `BatchOptions[I,O]` for type-dependent hooks. |
| S10 | not fixed — GO-008 distinguishes infallible core joins from fallible adapter flushes. Making the adapter discard a flush error or inventing errors for all joins would obscure that distinction. |
| S11 | not fixed — first mode wins. A second caller cannot revoke the owner's promised drain. No escalation contract has been agreed (GO-008). |
| S12 | fixed — repeated settings use the last value; contradictory settings fail validation (GO-004). |
| S13 | fixed — all twelve Composition sections contain a checked example. |
| S14 | fixed — added interceptor and collector exports, registration recipes and separate adapter stubs. |
| S15 | fixed — retry table distinguishes terminal, ordinary and unresolved categories. The ordinary-failure set remains a neutral open item; examples show explicit predicates. |
| S16 | fixed — identified the blocked emitter, including `Do`, and tied receiver cancellation to `Stop`. |
| S17 | fixed — `WithStartupLocalShare` matches the TypeScript setting. |
| S18 | fixed — policy page lists all observation fields and units. |
| S19 | fixed — stated the finite default invariant and positive bounds without choosing a number. |
| S20 | fixed — added `WrapDo` and `RetryDo` with a landing-page example. |
| S21 | fixed — replaced hand-paced worker waits with a borrowed throughput gate. |
| S22 | fixed — added a manually advanced clock and a two-launch simulation outside `synctest`. |
| N1 | fixed — `OccurredAt` and generated `ControllerID` identify the source. |
| N2 | fixed — documented stable `String` methods and used one for a bounded event label. |
| N3 | fixed — added capped `ExponentialBackoff`; random injection controls probabilistic priority, not hidden jitter. |
| N4 | fixed — compare elapsed virtual duration instead of `time.Time` identity. |
| N5 | fixed — buffered start notification and explicit repeat assertion. |
| N6 | fixed — explained ADR-0003 and the package name beside installation. |
| N7 | not fixed — keep strings for serialized correlation keys; a third generic parameter would reach every batch outcome for an optional feature. Dynamic keys stay comparable. |
| N8 | not fixed — the HTTP examples deliberately encode application-specific body limits and response policies; GO-016 keeps them recipes. |
| N9 | fixed — `gctx` identifies the derived errgroup context. |
| N10 | fixed — expanded GO-004, GO-008, GO-010 and GO-012 with the cross-cutting decisions and tradeoffs. |
| N11 | fixed — static lanes take `[]GroupOption`, not owner-level options. |
| N12 | fixed — README distinguishes an individual batch `Outcome` from the external value/error pair. |
| N13 | fixed — log the recovered stack before aborting a started response. |
| N14 | fixed — bounded stream submitters drain accepted rows separately from producer cancellation. |

Addendum before round 2 (author of record changed to Claude; no finding
deleted). Cross-language feedback superseded two dispositions above: **S19**
now goes further, because `WithMaxQueued` (and every other setting whose
portable default is `Undecided`) is required and checked by the harness
rather than described as a finite hidden default
([GO-004](decisions.md#go-004-how-are-settings-validated)); **S22** is now
covered by the shipped `limitfultest.ManualClock`
([GO-017](decisions.md#go-017-can-synctest-replace-clock)). The newcomer
programs were updated to the renamed `*RetryExhaustedError` and the required
queue bound; their friction comments are unchanged.

## Round 2 — 2026-12-19, tester model Claude Fable 5.1 (Anthropic)

Harness: `docs/go/v1/_dx-harness/check.sh` -> checked=183 passed=183 failed=0 skipped=0
(the docs as handed over, before this section was appended; the same run after
appending, which also compiles this section's blocks, is recorded at the end of
this round).

- Independent re-verification. I re-read every page and compared the stub
  with it symbol by symbol. One drift: the stub let `Retry` and `RetryDo`
  accept `WithObserver`, which no options table grants them (retry's hook is
  `WithOnAttempt`). Tightened in `stub/limitful/options.go`; all 183 blocks
  still pass, so no page relied on the undocumented acceptance.
- The gofmt gate is real. A throwaway `zz-gofmt-probe.md` with one misformatted
  block produced `FAIL zz-gofmt-probe.md:5 § Badly formatted block … gofmt -l
  reports the raw block`, `checked=184 passed=183 failed=1 skipped=0`, and
  `dxcheck` exit status 1 (re-run against a scratch docs directory to read
  the status). The probe was removed. The self-test (`go test ./tools/dxcheck`,
  `TestPipeline` and `TestRequiredSettings`) passes.
- Floor pass unchanged: only GO-009 option C needs go1.27.
- Structure audit: all twelve utility pages carry the ten required `##`
  sections in the brief's order; 183 Go blocks, 0 fragments; every
  intra-folder link and anchor resolves (the two sibling README links resolve
  once the three folders are merged, as the README says).
- Newcomer programs for this round live in `_dx-harness/newcomer/round2/`
  (`flakyhttp`, `batchinsert`, `tenants`). All three compile against the stub,
  are gofmt-clean, pass `go vet` and the required-settings check.
- Cross-language check against the Rust and Python READMEs (read-only): the Go
  README's Rust and Python columns match those guides' own spellings. Gaps found
  are B2 (`name` on `Wrap`), S4 (over-max policy names) and N8 (`Unbounded`).

### Blocking (must fix before v1)

- [B1] README § Conventions › Errors and outcomes (`httpStatus`); controller.md
  § Who stops what?; README § Names across bindings, row "Controller closed" —
  The docs make `ErrClosed` also match `ErrCancelled`. `httpStatus` has no
  `ErrClosed` case, so a controller that is shutting down returns **499
  "client closed request"**: the server left, not the client, a load balancer
  reads 499 as client fault and will not retry, and the README's own quick
  start answers 503 for the same situation. Every `errors.Is(err,
  ErrCancelled)` branch written before an `ErrClosed` branch has the same
  trap (retry-decorator.md's table makes `ErrClosed` terminal through this
  aliasing too). The siblings do not alias: Rust `Error::Closed` is its own
  variant, Python `ControllerClosedError` is a `RejectedError`, TypeScript
  `controller-closed` is its own category. Fix, one of: (a) stop aliasing
  `ErrClosed` to `ErrCancelled` and treat closed as a rejection category, like
  `ErrQueueFull`; or (b) if INV-10's "fail with cancellation" wording is the
  reason to keep it, state in controller.md § Recognize the source that
  `ErrClosed` must be tested **before** `ErrCancelled`, and fix the README
  example:

```go
package examples

import (
	"errors"
	"net/http"

	"github.com/MatanelGordon/Limitful/go"
)

const statusClientClosedRequest = 499

// httpStatus tests ErrClosed before ErrCancelled, because a closed
// controller also matches ErrCancelled (controller.md § Who stops what?).
func httpStatus(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, limitful.ErrClosed):
		return http.StatusServiceUnavailable // the server is leaving, not the client
	case errors.Is(err, limitful.ErrCancelled):
		return statusClientClosedRequest
	}
	return http.StatusInternalServerError
}
```

- [B2] controller.md § One job, a value or a reusable function; README § Names
  across bindings, row "Bind a function" — `Wrap` and `WrapDo` have no
  **`name`**. Naming contract Rule 2 takes option names from the TypeScript
  docs, and `docs/typescript/v1/controller.md` declares `name?: string` on the
  wrap options; Rust has `.name("charge")`, Python `name="charge"`, C#
  `Wrap(fn, name)`. The Go README's TypeScript column even omits it, showing
  `wrap(task, { deduplicateBy })`. The cost is observability: `Event` carries
  `ControllerID` and `JobID` but nothing identifies the *operation*, so a
  shared budget's events cannot be split into reads and writes, and `Wrap`
  cannot set `JobOptions.ID` to compensate. Fix: `WithName(string)
  WrapOption[I]`, an `Event.Operation string` field (empty for bare `Do`), the
  `name` restored in the README's TypeScript column, and a line in GO-002.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

// Proposed: name a wrapped operation so one budget's events split by operation.
type wrapNaming interface {
	WithName(name string) limitful.WrapOption[string]
}

type namedEvent struct {
	limitful.Event
	Operation string // "" for bare Do; the WithName value for wrapped calls
}
```

### Should fix

- [S1] async-accumulator.md § How it behaves, § Recipes › Drain a single input
  stream; decisions.md GO-012 (disagree in part) — A blocking `Submit` caps the
  batch size at the **number of concurrent submitters**. The recipe feeds eight
  submitters, so with `WithMaxBatchSize(100)` every batch holds at most eight
  rows; for a Kafka-partition or file-reader producer the bulk-insert win
  disappears, and the page never says so. Fix (docs, minimum): state "batch
  size ≤ concurrent submitters" in § How it behaves and size the submitter set
  to the intended batch size in the recipe. Fix (design, recommended): add a
  non-blocking submission beside `Submit`, where channels genuinely do the
  better job, so one goroutine can enqueue a batch and wait on receipts:

```go
package examples

import (
	"context"
)

// Proposed non-blocking submission beside Submit. Enqueue performs admission
// only (ErrQueueFull is still immediate); the receipt settles when the batch
// replies. Abandoning a receipt discards the result, as D-182 already allows.
type Receipt[O any] interface {
	Done() <-chan struct{}
	Result() (O, error)
}

type enqueuer[I, O any] interface {
	Submit(ctx context.Context, item I) (O, error)
	Enqueue(ctx context.Context, item I) (Receipt[O], error)
}

func importAll[I, O any](ctx context.Context, a enqueuer[I, O], rows []I) []error {
	receipts := make([]Receipt[O], 0, len(rows))
	var errs []error
	for _, row := range rows {
		r, err := a.Enqueue(ctx, row)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		receipts = append(receipts, r)
	}
	for _, r := range receipts {
		select {
		case <-r.Done():
			if _, err := r.Result(); err != nil {
				errs = append(errs, err)
			}
		case <-ctx.Done():
			return append(errs, ctx.Err())
		}
	}
	return errs
}
```

- [S2] channels.md § Fan out over many inputs; decisions.md GO-015 (disagree) —
  `Map` is 45 lines of `stop`/`cancel`/drain choreography that every service
  will paste and subtly break (the stop-select in the worker, the deferred
  drain, the feeder's early return are each easy to drop). Python exports
  `map`; Rust leans on `buffer_unordered`, an ecosystem export; Go has no
  ecosystem function that fans out *through admission* and yields results.
  GO-015's own "what would change this decision" (teams copying it unchanged)
  is guaranteed by publishing it as a recipe. Fix: export it as `limitful.Map`
  with exactly the recipe's semantics (completion order, early-exit joins,
  constant memory), keep channels.md as the explanation, and validate
  `workers <= 0` (today it silently yields nothing).
- [S3] decisions.md GO-008 (disagree in part); channels.md § Completion is a
  broadcast — "First mode wins" still blocks the standard escalation by the
  **same owner**: `grpc.Server.GracefulStop` then `Stop`, `http.Server.Shutdown`
  then `Close`. The round-1 reply ("a second caller cannot revoke the owner's
  promised drain") answers a different case. Fix: let the owner upgrade
  `Drain` to `CancelPending` (never the reverse), show the SIGTERM recipe from
  round 1 S11, and say which mode a later `Close` call returns.
- [S4] weighted-async-accumulator.md § Options and defaults; README § Names
  across bindings, row "Weighted over-max policy"; decisions.md GO-013 — Go
  spells the over-max policy `Strict`/`Flexible`; TypeScript says
  `reject`/`run-alone`, Rust `OverMaxPolicy::Reject`/`RunAlone`, Python
  `"reject"`/`"run-alone"`. Go follows the neutral utility page's words (and
  C#), so this is a TypeScript-versus-neutral split, but GO-013 does not record
  the choice, the README calls them "the neutral names" without a decision
  link, and `Flexible` does not say what happens (the item runs alone). In Go
  a bare `Reject` collides with `Overflow`'s `Reject`, so parity needs a
  qualified name. Fix: `limitful.OverMaxReject` and `limitful.OverMaxRunAlone`
  (or `RejectOverMax`/`RunAlone`), a sentence in GO-013, and a note for the
  owner that the neutral page and the TypeScript page disagree on this name.
- [S5] grouped-rate-controller.md, dynamic-group-controller.md,
  parallel-workers.md, async-accumulator.md, weighted-async-accumulator.md
  § Options and defaults; retry-decorator.md § Observability — `WithObserver`
  is used on `NewDynamicGroupController` and `NewParallelWorkers` in their own
  recipes (and on an accumulator in newcomer program 2), yet none of these
  tables lists it; only rate and throughput link to the common table. The
  retry page's "Use the attempt hook or `WithObserver` for awaited calls" reads
  as a `RetryOption`, which it is not (the stub now rejects it). Fix: a
  `WithObserver` row, or a "shared owner options: see controller.md" row, on
  every owner page; reword retry to "the controller's `WithObserver`".
- [S6] observability.md § Prometheus: pull current depth — `lfprom.NewCollector`
  accepts only `*limitful.RateController`. Throughput, grouped, dynamic,
  workers and both accumulators have no collector, so newcomer program 3 (both
  rounds) exported the dynamic owner's depth by hand. Fix: one small interface
  every queue owner satisfies, and a constructor over it:

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

// Proposed: every queue owner exposes its queue counters through one method,
// so a single collector constructor serves rate, throughput, grouped, dynamic
// and both accumulators instead of *RateController alone.
type QueueOwner interface {
	QueueSnapshot() limitful.QueueSnapshot
}
```

- [S7] controller.md § Who stops what? ("Pass **that** context to downstream
  calls"); README § Conventions › Cancellation and deadlines ("never the
  captured request context"); decisions.md GO-007 — A per-request deadline on
  the *work* is not expressible: the work context drops the caller's deadline,
  `JobOptions.Deadline` bounds only the start, and `WithExecutionTimeout` is
  per gate. Both rounds' program 1 needed `context.WithDeadline(work, dl)`,
  which the pages neither show nor forbid. Fix: one sentence and a three-line
  example in controller.md saying that re-deriving a **deadline** (not
  cancellation) from the caller onto `work` is allowed and is how one request
  bounds its own I/O, or say it is unsupported and why; add it as a
  sub-question to the GO-007 owner decision.
- [S8] controller.md § Per-call settings (`Cost *int`, `new(2)`); decisions.md
  GO-004 — A pointer-to-int in a value struct, written with the 1.26-only
  `new(expr)`, reads as a port of `cost?: number`. The Go idiom is zero value
  means default: `Cost int`, `0` = one credit, any non-zero value on a rate
  gate is `ErrInvalidJobOptions` (D-116 still holds). The only thing lost is
  rejecting an explicit zero, which nobody means to write. Fix: `Cost int`,
  and record the zero-value rule in GO-004.
- [S9] README § Two users, one surface › Advanced — `Deadline:
  time.Now().Add(500 * time.Millisecond)` is computed **inside** the retry
  closure, so each of three attempts gets a fresh 500 ms start budget and,
  with the 2 s backoff cap, a "500 ms deadline" charge can take about five
  seconds to fail. The Rust README's twin example says "one start budget for
  all attempts". Fix: compute the deadline once outside `Retry`, or say in the
  comment that per-attempt budgets are intended.
- [S10] README, controller.md, retry-decorator.md, parallel-workers.md,
  adaptive-capacity-policy.md (round 1 S7, narrowed) — The author kept
  contract stems (`Wait`, `Drain`, `Queued`), which is fair. The remaining
  unprefixed constants are **not** contract names and stay ambiguous at the
  call site: `WithRetryPriority(limitful.None)` and `limitful.Full`,
  `limitful.Immediate`/`Deferred`, `limitful.Strict`/`Flexible`,
  `limitful.Computed`/`Statistical`, event kinds `limitful.Failed` and
  `limitful.Sample`, and `Observation.Throttled` (a count) beside
  `limitful.Throttled` (a class). Fix: `RetryPriorityFull`/`RetryPriorityNone`,
  `SamplingImmediate`/`SamplingDeferred`, `OverMax…` (S4),
  `EstimateComputed`/`EstimateStatistical`, `EventFailed`/`EventSample`;
  record the rule "contract stems bare, library-only families prefixed" in
  GO-010.
- [S11] controller.md § intro; grouped-rate-controller.md § How it behaves;
  dynamic-group-controller.md § How it behaves — `For(input)` returns a
  `*GroupGate` "with `Do` and `DoWith`", but no page says it satisfies
  `Controller` and `JobController`, so `limitful.Call(ctx, c.For(k), fn)` and
  `limitful.CallWith(ctx, c.For(k), job, fn)` are discovered by compiling
  (newcomer program 3). Fix: one sentence in controller.md § intro and one
  `Call` through a lane in a grouped recipe.
- [S12] throughput-controller.md § Composition; dynamic-group-controller.md
  § Composition — Both nest gates (`pace.Do(a, func(work) { return pool.Do(work,
  get) })`), but neither says that the inner gate's `*limitful.Error` returns
  from the outer `Do` as `*TaskError{Err: *Error}`. A type switch on the outer
  result therefore classifies an inner `ErrQueueFull` as a task failure, and
  the surrounding `RetryDo` with no predicate retries it as an "ordinary
  failure". Fix: one sentence in each Composition section, and `errors.Is`
  (never a type switch) in nested examples:

```go
package examples

import (
	"context"
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

// An inner refusal returns from the outer gate as *TaskError{Err: *Error}:
// classify nested results with errors.Is, never with a type switch.
func nested(ctx context.Context, pace, pool limitful.Controller, get func(context.Context) error) (busy bool, err error) {
	err = pace.Do(ctx, func(work context.Context) error { return pool.Do(work, get) })
	return errors.Is(err, limitful.ErrQueueFull), err
}
```

- [S13] README § 60-second quick start, rate-controller.md § Options and
  defaults, async-accumulator.md § Options and defaults — Every required
  bound (`WithMaxQueued`, `WithMaxWaiting`, batch size, interval) is a number
  the newcomer must invent, and no page offers sizing guidance; this was the
  first friction item in round 1 and it is unchanged. Fix: a short "Sizing"
  paragraph on controller.md (queue ≈ concurrency × tolerable wait ÷ mean
  latency; waiting room from retained memory per request; batch size from the
  bulk statement's parameter limit; interval from acceptable added latency),
  linked from each Options table.

### Nice to have

- [N1] decisions.md GO-016 § Why — "every HTTP-only application would download
  and verify go-redis" overstates it: since Go 1.17 module graph pruning,
  `go build` fetches only the modules of packages actually imported, and
  `govulncheck` reports reachable symbols. Separate modules are still right
  (independent client-library versions); correct the rationale.
- [N2] README § Names across bindings, row "Probe" — Go renames TypeScript's
  `timeout` to `WithRefreshTimeout`, as Rust (`refresh_timeout`) and Python
  (`refresh_timeout=`) do, but only the siblings record the deviation in their
  tables. Add it to the row.
- [N3] channels.md § Fan out over many inputs — `Map` with `workers <= 0`
  starts no workers and silently yields nothing. Validate it (panic like
  `make(chan T, -1)`, or clamp to 1) and say so.
- [N4] adaptive-capacity-policy.md § Options and defaults — `WithSafety(func()
  (bool, bool))` returns two unnamed booleans. Return a `Safety{Safe, Fresh
  bool}` value, or name the results in the function type.
- [N5] throughput-controller.md § Options and defaults — `WithSmooth(bool)`:
  `WithSmooth(false)` is a no-op. Go options usually read `WithSmoothing()`;
  Rust turned it into `Pacing::Smooth`.
- [N6] probe.md § Observability; decisions.md GO-014 — A reader that wants to
  react to a new reading must subscribe to the generic `Event` stream (no
  `T` in it) and then call `Snapshot()`, two steps and a race. Rust publishes
  through `tokio::sync::watch`. Add `Changed() <-chan struct{}` (latest-wins,
  buffer one) to `Probe[T]`.
- [N7] retry-decorator.md § Options and defaults — Reusing a retry policy
  across a service means sharing a `[]limitful.RetryOption`; the page never
  shows that. Show it once, or offer a reusable `RetryPolicy` value with
  `Do`/`Call` methods.
- [N8] controller.md § Common options and defaults — `Unbounded` appears in one
  table cell and nowhere else; Rust and Python call it `UnboundedWait`. Rename
  to `limitful.UnboundedWait` and add it to the README's Overflow row.
- [N9] rate-controller.md § Testing; controller.md § Who stops what? — When the
  execution timer fires and the callback then returns `nil`, nothing says
  whether the caller sees `ErrTimedOut` or success. One sentence.
- [N10] controller.md § One job… — Deduplication exists only through `Wrap`;
  a `Do` caller must restructure to a wrapper to get `ErrAlreadyQueued`. Say
  so, or add a dedup key to `JobOptions` for `DoWith`.
- [N11] Cross-language, for the coordinator (sibling pages are read-only here):
  the Python README's Go column says "A bounded channel worker pool or a lazy
  `iter.Seq2` recipe" for fan-out, which predates Go's `Map` recipe; and the
  Go README's Rust test-clock cell shows `clock.advance(d).await`, which the
  Rust README does not show (it shows `.clock(ManualClock::new())` only).
- [N12] grouped-rate-controller.md § How it behaves — `For(input)` returns a
  `*GroupGate` per call, an allocation on every request. A small value type
  would do.
- [N13] _dx-harness/README.md — the round-1 newcomer programs predate
  `CallWith`, `WrapDo`, `ExponentialBackoff` and the typed group configs; the
  README now says which round each directory belongs to.

### Devil's advocate

Written as the strongest honest case against each pick, including options the
record did not list. Verdicts: **pick holds**, **pick should change to …**,
or **needs owner decision**.

- [DA-GO-001] Go's own concurrency primitives are acquire/release
  (`semaphore.Weighted`, `sync.Mutex`), and a callback-only API forces a
  closure around every call site, makes `defer`-shaped flows awkward, and
  turns a long gRPC or WebSocket session into "run the whole session inside
  `Do`". The leak argument against permits is weaker than stated: Go
  developers write `defer sem.Release(1)` daily, and a `Slot` with
  `Release(err error)` would let the controller still observe the outcome,
  emit `ItemComplete` and classify the error, which removes the second "con".
  The channel option's con is a strawman too: every Go worker pool sends job
  pointers with a cancelled flag checked at dequeue; only INV-7's "frees
  capacity immediately" is beyond a channel. — Verdict: pick holds (`Do`
  gives the controller both moments, start and finish, with no caller
  discipline), but the DR should name a future `Acquire(ctx, JobOptions)
  (*Slot, error)` adapter for long-lived leases rather than ruling it out.
- [DA-GO-002] C#'s operation-plus-limiter split buys typed `Run(input)` and a
  per-operation **name** that shows up in events and metrics; Go's single
  controller has no operation identity at all, so a shared database budget
  cannot report reads and writes separately, and Rust and Python both kept
  `name` on `wrap`. "One `*sql.DB` for all queries" is the right analogy, but
  `database/sql` still lets you see which statement ran. — Verdict: pick holds
  on ownership; it must grow `WithName` on `Wrap` and an operation field on
  `Event` (B2).
- [DA-GO-003] Capturing arguments in a closure means the controller is blind to
  the input for `Do`: deduplication and routing exist only through `Wrap` and
  `For`, so a `Do` caller who later needs `ErrAlreadyQueued` must restructure
  into a wrapper. The generic `I` on `Wrap` fixes one input type, so
  multi-argument functions need a struct or a closure anyway, which is the
  ceremony the DR says it avoids. — Verdict: pick holds (closures are how Go
  passes work to `errgroup`, `http.HandlerFunc` and friends); document the
  dedup limitation (N10).
- [DA-GO-004] "Required option" is an oxymoron a Go reviewer will flag:
  `With*` means optional everywhere in the ecosystem, zero-config constructors
  are the norm (`http.Client{}`, `grpc.NewClient(target)`), and the harness
  needs a bespoke AST checker precisely because the type system cannot
  express the rule. The listed options miss one: a small **limits struct** for
  the defining values, `NewRateController(limitful.RateLimits{Concurrency: 8,
  MaxQueued: 100}, opts...)`, has named fields at the call site (no swap), a
  visible `MaxQueued: 0`, and when the owner picks a default the zero value
  becomes it with no API change. On the owner questions: Rust and Python
  already require `max_queued`, so "portability" is achieved either way; what
  requiring it costs is that every newcomer invents a number with no basis
  (round 1 and round 2 friction), and a required value you cannot size is not
  safer than a documented finite default. — Verdict: needs owner decision. My
  recommendation: a portable `max_queued` default (the 1024 draft candidate)
  for v1, keep `attempts`, delay, batch size and over-max required (they have
  no universal value), read an unset execution timeout as none, and whichever
  way it goes, ship the sizing paragraph (S13).
- [DA-GO-005] Wrapping the user's error in `*TaskError` is un-Go-like: no
  standard callback API (`errgroup`, `sql.Tx`, `http.HandlerFunc`) wraps the
  error you return, so `err.(*MyErr)` assertions and `switch err.(type)` break
  and every classifier needs the peel; Python passes the exception through
  unchanged and Rust types it as `Error::Task(E)`. Returning the user's error
  **as is** and reserving `*limitful.Error` for refusals would make the type
  switch "ours or yours" in one case. — Verdict: pick holds: naming contract
  Rule 3 fixes `*TaskError` for Go, `Unwrap` keeps `errors.Is`/`As` working,
  and nested gates (S12) show why the wrapper disambiguates; document the
  direct-assertion pitfall where S12 lands.
- [DA-GO-006] A free function means retry policy is re-stated at every call
  site (`Retry(ctx, func(a) { return Call(a, c, fn) }, opts...)`), while Rust's
  `Retry::attempts(3).delay(d)` is a reusable value and Python's `@retry` is
  applied once; Go's idiom for reusable policy is a struct with a method
  (`http.Client`, `backoff.ExponentialBackOff`), and `WrapRetry(c, fn, opts...)`
  would give the "configure once, call many" shape `Wrap` already gives the
  gate. — Verdict: pick holds on ordering (outside the gate is correct and the
  `cenkalti/backoff` v5 precedent uses functional options too); add a reusable
  policy value or show option-slice sharing (N7).
- [DA-GO-007] The single strongest Go convention is that `ctx` cancellation
  flows down. `context.WithoutCancel` was added for after-response work, not
  as the default for request work. With the pick, a client disconnect no
  longer stops a database query inside the gate (`database/sql`, `net/http`
  and gRPC all shed load on cancellation today), the caller's deadline is
  dropped so the work is unbounded unless every adapter remembers
  `WithExecutionTimeout` (the pages now *require* it, which is the default
  confessing it is wrong for adapters), and the caller's goroutine is held
  until the callback returns anyway, so cancellation buys the Go caller
  nothing. D-182 was written for runtimes where the job runs in a
  library-owned task; in Go the job runs on the caller's goroutine, so
  forwarding cancellation costs nothing in D-182's terms except the
  "payment halfway" case, which is exactly what the application's own
  `context.WithoutCancel` is for. Propagating at least the **deadline**
  (round 1 S2) is not forbidden by D-182's wording. — Verdict: needs owner
  decision. The timing question (option 1, outcome when the callback returns)
  is right for Go; the detached-context default should be re-asked together
  with S7, with "forward the deadline, not the cancellation" as a third
  option.
- [DA-GO-008] Go's graceful-shutdown shape is `Shutdown(ctx) error`
  (`http.Server`, `grpc.Server.GracefulStop` then `Stop`); operators write
  grace periods, and a `Close` that can block forever on a stuck job with no
  execution timeout is a SIGTERM hang the docs answer with "run it in a
  goroutine and `select`", which is the API admitting it lacks the thing
  everyone writes. "First mode wins" forbids the escalation the two standard
  servers both support. Three `Close` shapes and no `io.Closer` compatibility
  is the other cost. — Verdict: pick should change to allow the same owner to
  escalate `Drain` → `CancelPending` (S3); the blocking `Close` + `Done()`
  pair itself holds, because a timed-out `Shutdown` cannot say what still runs.
- [DA-GO-009] A 1.26 floor excludes fleets on 1.24/1.25 and distribution-packaged
  Go; nothing in the surface *needs* 1.26 beyond conveniences (`new(expr)`,
  `errors.AsType`, `WaitGroup.Go`, stable `synctest`), and a 1.23 floor costs
  only `errors.As` with a variable and `wg.Add`/`Done`. Libraries routinely
  support more than the two releases the Go team does. — Verdict: pick holds:
  deterministic `synctest` tests on every page are worth the floor, and the
  one 1.26-only construct in the API shape (`new(2)` for `Cost`) disappears
  with S8.
- [DA-GO-010] Channel subscribers are right, but *blocking the goroutine
  inside `Do`* when a telemetry consumer is slow inverts priorities; no Go
  telemetry path does this (`runtime/metrics`, the OpenTelemetry SDK's batch
  processor, Prometheus scraping are all best-effort), and the Go idiom for
  fan-out is `select` with `default` plus a dropped counter. Lossless delivery
  matters for exactly one event, the deferred queue's `RetryFinished`, which
  already has a dedicated required callback. A forgotten subscription that
  stalls every job is the kind of liveness bug Go users do not expect from
  metrics. — Verdict: needs owner decision: the neutral contract would have to
  permit lossy non-terminal telemetry; if it does, `Subscribe` should drop and
  count (`Subscription.Dropped()`) and `WithObserver` stays synchronous and
  lossless.
- [DA-GO-011] Python omitted the utility; "N consumers over a channel" is six
  lines of Go, resizable counts are rare, and what services actually lack is a
  **resizable pool over a channel** (`errgroup.SetLimit` cannot change), which
  `ParallelWorkers` does not offer either: its work function must fetch its own
  input, so a user with a channel of jobs writes the `select` inside the body
  and gets no backpressure from the utility. A channel enthusiast would ask
  for `limitful.Consume(ctx, in <-chan T, fn, WithMaxWorkers(8),
  WithSample(..))`. — Verdict: pick holds (the neutral contract defines
  recurring work, and INV-8/D-183 are worth owning); add a recipe showing `Run`
  with a `select` on an input channel so the channel-fed case is first-class in
  the docs.
- [DA-GO-012] This is the decision where channels genuinely win and the record
  dismisses them in one phrase ("no channel of promises"). A blocking `Submit`
  makes batch size equal to concurrent submitters, so a single-stream producer
  (Kafka partition, file reader, `ingest` recipe) gets eight-row batches from a
  500-row configuration. A per-item receipt channel is cheap in Go, is how
  Kafka producers and `database/sql` batchers report asynchronously, keeps
  INV-7 (admission still happens in `Enqueue`), and abandoning a receipt is
  the D-182 discard. — Verdict: pick should change: keep blocking `Submit` as
  the simple path and add a non-blocking receipt form (S1).
- [DA-GO-013] Go has no overloading, so a second constructor and a second type
  double the surface where one `WithWeight(max, fn)` option taking the pair
  *together* would make the incomplete-pair bug impossible, which was the only
  con against the shared type. And the names: `Strict`/`Flexible` are
  neutral-page words three of four bindings do not use, and `Flexible` does
  not say what happens. — Verdict: constructor pick holds (cross-language
  utility name, required positional pair); the policy names should change
  (S4).
- [DA-GO-014] Rust publishes through `tokio::sync::watch`, which is a retained
  value **plus** a wake-up; Go's equivalent is a latest-wins `Changed()
  <-chan struct{}`. Option A in the record (an unbuffered sample stream where
  readers compete) is not what a Go developer would propose, so the record
  rejects the weak form of the channel idea. — Verdict: pick holds for
  `Current`/`Snapshot`; add the change notification (N6).
- [DA-GO-015] Exporting nothing "because `errgroup` and `conc` exist" ignores
  that neither yields results through admission with bounded producers; the
  recipe is the only Go code in the proposal that most users will copy
  verbatim, and copying 45 lines of select/stop/drain is exactly what `iter`
  and `WaitGroup.Go` were added to spare people. The "fixes result order and
  early-exit behavior for every caller" con applies equally to `errgroup.Go`
  and nobody minds. — Verdict: pick should change: export `limitful.Map` (S2).
- [DA-GO-016] Nested modules in one repository mean a tag per directory, a
  compatibility matrix, and the replace-directive dance during development;
  the stated cost of one module (every app downloads go-redis) is largely
  untrue since module graph pruning, and `govulncheck` reports only reachable
  code. — Verdict: pick holds (independent versioning against go-redis, grpc
  and otel majors is real); fix the rationale (N1).
- [DA-GO-017] With `synctest` in the standard library, a second time
  abstraction and a `limitfultest` package duplicate the toolchain; every Go
  `Clock` interface (`clockwork`, `benbjohnson/clock`, k8s) is incompatible with
  the next, and `AfterFunc` returning `func() bool` needs glue to adapt any of
  them. — Verdict: pick holds: D-103 and the simulation case need a public
  clock, and the two-method interface is the smallest one that can exist.
- [DA-GO-018] Nothing to argue against translating rather than porting; the
  one thing Effect gives that Go loses is *enumerated* failure sets, and the
  record's consequence ("document error sets on each page") is not yet met by
  godoc. — Verdict: pick holds; list each function's error categories in its
  doc comment when the code exists.

### Newcomer friction log

Programs: `_dx-harness/newcomer/round2/{flakyhttp,batchinsert,tenants}`.
All three compile, are gofmt-clean, pass vet and the required-settings check.

1. **Flaky HTTP API** (8 in flight, retry, per-request deadline)
   - Better than round 1: `CallWith` carries the start deadline without a
     captured result variable, `ExponentialBackoff` exists, and the retry
     table told me what is terminal.
   - Still had to invent `WithMaxQueued(64)` and the execution timeout with
     no sizing guidance (S13).
   - The caller's deadline cannot bound the HTTP call; only the start. I left
     it that way because the pages neither show nor forbid
     `context.WithDeadline(work, dl)` (S7).
   - Jitter is still hand-written: `ExponentialBackoff` has none and
     `WithRandom` is for probabilistic priority only.
   - The "ordinary failure set is Undecided; supply a predicate" row made me
     write `shouldRetry` explicitly; good, but the default is then a trap for
     anyone who skips the table.
   - `e.Stage.String()` worked because observability.md documents `String()`.
2. **Batched inserts** (64 producers, bounded queue, shutdown)
   - Eight settings before the first row; no ratios suggested (S13).
   - `WithObserver` on the accumulator is not in its table; I guessed from
     README § Events (S5).
   - The shutdown recipe is now learnable: stop producers, `Close(Drain)`,
     then `db.Close()`, with `context.WithoutCancel` for accepted rows (from
     the `ingest` recipe). It took three pages to assemble.
   - Positional correlation makes `RETURNING` order my problem; rows without
     a natural string key have no keyed alternative.
   - Reading the `ingest` recipe I realized batch size cannot exceed the
     submitter count; the page does not say it (S1).
3. **Per-tenant throttling** (dynamic groups, slog plus Prometheus hook)
   - `ConcurrencyGroup`/`ThroughputGroup` are a clear improvement over the
     `Per` pointer; `WithGlobalConcurrency` is now one name.
   - A plan with both "4 at once" and "600/min" still needs two owners and a
     non-atomic nest; the composition recipe shows it, but it remains the
     common case expressed as a workaround.
   - No "unlimited" `ThroughputGroup`, so tenants without a start-rate limit
     get a very large number.
   - `*GroupGate` satisfies `JobController` only by compiling (S11).
   - An inner refusal came back as `*TaskError`; I switched to `errors.Is`
     after reading controller.md's warning (S12).
   - `lfprom.NewCollector` takes only `*RateController` (S6).
   - `e.Kind.String()` as a bounded label and "no tenant keys in labels" came
     straight from observability.md: good.

### What already works well (keep it)

- The simple path holds and is shorter than round 1 in practice:
  `NewRateController(8, WithMaxQueued(100))`, check `err`, `defer
  Close(Drain)`, `Do`. The required bound is labeled at the call site, so the
  "which int is which" risk is gone.
- `Controller` stays one method; `JobController` adds `DoWith`; `Call`,
  `CallWith`, `Wrap`, `WrapDo` cover value and error-only shapes without
  `struct{}{}` adapters. Advanced options never change the simple call.
- `*Error{Kind, Stage}`, `*TaskError`, `*RetryExhaustedError` with
  `Unwrap() []error` and `Last()`: idiomatic, and "classify the direct result
  before wrapping" is a genuinely useful rule.
- The required-settings check in the harness enforces GO-004 on every
  example; the self-test proves the pipeline can fail; the gofmt gate is real.
- Retry sits outside every gate on every page; no example holds a slot during
  backoff, uses an unbounded queue, drops the oldest, or retries cancellation.
- channels.md is the best page in the set: the verified `Example_queue`
  counterexample, the complete `Map` recipe with early-exit joins, the
  `iter.Seq2` lazy reader, and `Done()` as a broadcast are exactly how a Go
  developer wants these explained.
- Every utility page has a deterministic `synctest` test; `ManualClock` plus
  `synctest.Wait()` gives exact-instant assertions, and the "choose a time
  source" table says which to use when.
- The integrations recipes remain careful: a rejected request body is closed,
  the body is buffered inside the gate, the middleware never writes twice,
  the gRPC interceptors preserve task status and the stream wrapper overrides
  only `Context()`.
- decisions.md: 18 records, every option compiled, every record with an owner
  table and a readable Why; the owner-decision table at the top is exactly
  what the brief asked for.
- The README's Siblings table matches the Rust and Python READMEs' own
  spellings for every row I could verify.

Final harness run for this round, with this section's five blocks included:
`docs/go/v1/_dx-harness/check.sh` -> checked=188 passed=188 failed=0 skipped=0
(exit 0; floor pass unchanged; `newcomer/` and `newcomer/round2/` gofmt, vet
and required-settings clean).

### Author response

Answered by the author of record (Claude). Harness after these changes:
`docs/go/v1/_dx-harness/check.sh` -> checked=203 passed=203 failed=0 skipped=1
(the one skip is the `Map` signature listing in channels.md, marked as a
fragment; gofmt, vet, required-settings and the self-test all pass, and both
newcomer trees are clean); `check_docs.py docs/go/v1 go 2` passes.

| ID | Disposition |
| --- | --- |
| B1 | fixed — `ErrClosed` is its own rejection category and no longer matches `ErrCancelled`. A job already queued when `Close(CancelPending)` runs is `ErrCancelled` at `Queued` with `ErrClosed` as its cause, matching Rust and Python. README `httpStatus` maps `ErrClosed` to 503 before any cancellation case; the naming row, controller.md and the retry table (which now lists `ErrClosed` as terminal on its own merits) follow. |
| B2 | fixed — `limitful.Named(c, name) JobController` names an operation and every job through it carries `Event.TaskName` (GO-019). Not `WithName`: Go cannot infer `WithName[I]`'s type argument from a string, so every call would read `WithName[Refund]("refund")`. The README's TypeScript column shows `name` again; GO-002 notes the identity. |
| S1 | fixed — both accumulators add `Enqueue(ctx, item) (*Receipt[O], error)`; the page states that a batch never exceeds the number of goroutines blocked in `Submit`; the single-reader `ingest` recipe now keeps a bounded window of receipts. GO-012 changed (Option C). |
| S2 | fixed — `limitful.Map` and `MapResult[I, O]` are exported with the recipe's semantics; channels.md explains them. GO-015 changed. |
| S3 | not fixed in behavior — escalation is portable shutdown semantics: Rust (RS-008) and Python (PY-013) specify "first mode wins", and D-227 says the shared rule needs one cross-language decision, so a Go-only escalation would make identical code shut down differently. It is now an owner decision in GO-008, with escalation as the recommendation for every binding. controller.md says what a later `Close` does (waits for the shutdown in progress), and channels.md shows the SIGTERM grace recipe with today's semantics. |
| S4 | fixed — `OverMaxReject` and `OverMaxRunAlone` (prefixed because a bare `Reject` is the overflow policy). GO-013 records the choice and tells the owner that the neutral page still says `Strict`/`Flexible`. |
| S5 | fixed — a `WithObserver` row on grouped, dynamic, workers, both accumulators, probe and throughput; retry says the hook is `WithOnAttempt` and `WithObserver` belongs to the gate. |
| S6 | fixed — `lfprom.NewCollector(name, func() limitful.QueueSnapshot)` serves every queue owner, because every owner's snapshot embeds `QueueSnapshot`; the example registers a rate and a dynamic owner. |
| S7 | fixed — controller.md § Who stops what shows re-deriving the caller's deadline onto `work` as the supported per-request bound; GO-007 adds Option C and a second owner question. |
| S8 | not fixed — the shared contract requires an explicit zero cost to fail (controller-contract rule 2, identical numeric rules under INV-13), and the realistic zero is a computed one (`rows / 100` on a small export) that `Cost int` would silently turn into one credit. GO-004 records the argument both ways. |
| S9 | fixed — the advanced README example computes the start deadline once, so all attempts share one budget, and says so. |
| S10 | fixed in part — `RetryPriorityFull`, `RetryPriorityNone`, `RetryPriorityProbabilistic`, `SamplingImmediate`, `SamplingDeferred`, `OverMaxReject`, `OverMaxRunAlone`, `EstimateComputed`, `EstimateStatistical`, `UnboundedWait`. Event kinds stay bare: they are contract names, read inside `switch e.Kind`. GO-010 states the rule. |
| S11 | fixed — controller.md intro and the dynamic page say `*GroupGate` (and a `Named` view) is a `JobController`; the grouped "Run a payment" recipe adds `CallWith` through a lane. |
| S12 | fixed — controller.md § Recognize the source adds "Nested gates" with a checked example; the throughput and dynamic Composition sections say an inner refusal arrives as `*TaskError{Err: *Error}` and their retries use an `errors.Is` predicate. |
| S13 | fixed — controller.md § Sizing the bounds gives a starting formula and example for each required number, linked from the README quick start and the rate and accumulator tables. |
| N1 | fixed — GO-016's Why now rests on per-module versioning, not download size, and credits module graph pruning. |
| N2 | fixed — the Probe naming row records `timeout` → `WithRefreshTimeout`. |
| N3 | fixed — `Map` panics for `workers < 1`, documented like `make(chan T, -1)`. |
| N4 | fixed — the table shows the named results `func() (safe, fresh bool)` that the signature already has; no new type. |
| N5 | not fixed — `WithSmooth(cfg.Smooth)` lets configuration toggle smoothing without branching at the call site, and TypeScript's `smooth` is a boolean too. |
| N6 | fixed — `Probe.Changed() <-chan struct{}`, latest-wins, with a recipe; GO-014 Option C. |
| N7 | fixed — retry-decorator.md shows one policy as a `[]limitful.RetryOption` spread at each call site, with an override appended. |
| N8 | fixed — `UnboundedWait`, also in the README Overflow row. |
| N9 | fixed — after the execution signal, an error from the callback is `ErrTimedOut` at `Execution` with that error as `Cause`; a `nil` return still succeeds, as the neutral flow says. |
| N10 | fixed — controller.md § Name an operation says deduplication exists only on `Wrap`/`WrapDo`; `Named` now names `Do` callers too. |
| N11 | fixed on the Go side — the Siblings Rust test-clock cell now shows `.clock(ManualClock::new())`. For the coordinator: the Rust and Python READMEs' Go columns predate `limitful.Map` and `Named`. |
| N12 | not fixed — one pointer view type keeps `For` consistent with `Named` and with pointer-receiver interface satisfaction; a non-escaping view stays on the stack, and converting a value type to `Controller` would allocate anyway. |
| N13 | fixed — the tester's harness README update already states which round each newcomer tree belongs to; no further change. |

Devil's advocate:

- DA-GO-001 → pick holds because `Do` observes start and finish with no caller discipline; the record now names a future `Acquire(ctx, JobOptions) (*Slot, error)` lease adapter with `Release(err)` instead of ruling leases out.
- DA-GO-002 → pick holds because one owner per budget keeps one queue, snapshot and shutdown; operation identity is added by `Named` and `Event.TaskName` (B2, GO-019).
- DA-GO-003 → pick holds because closures are how Go hands work to `errgroup` and handlers; the dedup limitation is documented and `Named` covers naming for `Do` callers (N10).
- DA-GO-004 → needs owner decision (kept in the owner table). The record now carries the reviewer's case and a portable-default recommendation, adds Option E (a limits struct) to the comparison, and ships sizing guidance (S13).
- DA-GO-005 → pick holds because naming-contract Rule 3 fixes `*TaskError` for Go, `errors.As`/`Is` see through it, and nested gates are only distinguishable with it; the direct-assertion pitfall is documented (GO-005, controller.md Nested gates).
- DA-GO-006 → pick holds because outside-the-gate ordering is correct and functional options match `cenkalti/backoff` v5; a reusable policy is a shared option slice (N7).
- DA-GO-007 → needs owner decision (kept, now two questions in the owner table). GO-007 adds Option C, "keep the deadline, drop the cancellation", with the reviewer's argument, and controller.md documents re-deriving the deadline per request (S7).
- DA-GO-008 → changed in part: escalation is now an owner decision in GO-008 with escalation recommended for every binding; Go keeps "first mode wins" until then for parity with Rust and Python (S3). The blocking `Close` + `Done()` pair holds.
- DA-GO-009 → pick holds because deterministic `synctest` tests and `errors.AsType` justify 1.26; `new(expr)` stays with `Cost *int` (S8), and 1.26 has it.
- DA-GO-010 → needs owner decision (added to the owner table). GO-010 adds Option C, a lossy subscription with `Dropped()`, and the reviewer's argument; lossless stays until the neutral contract allows loss.
- DA-GO-011 → pick holds because INV-8 and D-183 are worth owning; parallel-workers.md adds a channel-fed recipe with backpressure and a backlog sampler.
- DA-GO-012 → changed: `Enqueue` receipts join blocking `Submit` (S1, GO-012 Option C).
- DA-GO-013 → pick holds for the distinct constructor (cross-language utility name, required pair); changed: the policy names are `OverMaxReject`/`OverMaxRunAlone` (S4).
- DA-GO-014 → pick holds for `Current`/`Snapshot`; changed: latest-wins `Changed()` added (N6, GO-014 Option C).
- DA-GO-015 → changed: `limitful.Map` is exported (S2, GO-015).
- DA-GO-016 → pick holds because per-module versioning against go-redis, grpc and otel majors is real; the rationale is corrected (N1).
- DA-GO-017 → pick holds because D-103 and simulations need a public clock and two methods is the smallest adaptable interface; the counter-argument is recorded in GO-017.
- DA-GO-018 → pick holds; GO-018 now says each function's doc comment lists its error categories once code exists.
