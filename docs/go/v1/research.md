# Go v1: what the reference libraries actually buy us

Research check, 18 December 2026; test-double row added 19 December 2026. These are precedents, not dependencies or
claims that Limitful already ships. [Decisions](decisions.md) compares the
alternatives; [start here](README.md) for the interface.

| Source checked | What to borrow | Where to stop |
| --- | --- | --- |
| [Go support policy](https://go.dev/doc/devel/release), [1.27 language changes](https://go.dev/doc/go1.27#language) | Target the older supported release, 1.26, rather than the scaffold's 1.21. | Even on 1.27 generic methods neither appear in nor implement interfaces. Keep the result type on a function. |
| [Weighted semaphore source](https://github.com/golang/sync/blob/master/semaphore/semaphore.go) | The caller waits; a removable list holds waiters, channels wake them. Acquisition cancellation doesn't revoke a successful acquire. | FIFO head blocking avoids starving large requests but doesn't resolve D-116. Don't offer weighted concurrency. |
| [errgroup](https://github.com/golang/sync/blob/master/errgroup/errgroup.go), [conc](https://github.com/sourcegraph/conc/blob/main/pool/error_pool.go) | Bound fan-out before spawning; join in the calling scope. `errgroup` returns the first error; `conc` offers aggregation. | `SetLimit` cannot change with active goroutines. Neither a join nor a worker count is per-call admission. |
| [Runtime channels](https://github.com/golang/go/blob/go1.26.0/src/runtime/chan.go), [iter](https://pkg.go.dev/iter) | Close broadcasts; a short result stream can have one owning sender. `yield` returning false gives a synchronous producer a stop signal. | Buffer capacity is immutable. Pending senders are separate from buffered elements. Receiving only the head cannot remove a cancelled middle element. See the [counterexample](channels.md). |
| [Uber options](https://github.com/uber-go/guide/blob/master/src/functional-option.md), [backoff v5](https://github.com/cenkalti/backoff/blob/v5/retry.go) | Opaque, additive constructor options; generic retry with a typed return value. | No per-job option closures or last-error-only exhaustion. Use the [error tree](https://pkg.go.dev/errors) and typed wrappers. |
| [Context](https://pkg.go.dev/context#WithoutCancel), [synctest](https://pkg.go.dev/testing/synctest) | Derive the work's context from the caller's; `WithoutCancel` is the caller's own opt-out for work that must outlive it. Exercise timers inside a bubble that advances at durable blocking points. | An execution timer needs its own signal. A test bubble cannot inject production time or control a live Redis server. Keep D-103. |
| [httptest](https://pkg.go.dev/net/http/httptest), [k8s clock testing](https://pkg.go.dev/k8s.io/utils/clock/testing) | Ship test doubles in a `…test` package beside the code they fake; a fake clock that moves only when stepped. Hence `limitfultest.ManualClock` ([GO-017](decisions.md#go-017-can-synctest-replace-clock)). | Production code never imports the test package; `synctest` stays the default for tests that only need virtual time. |
| [RoundTripper](https://pkg.go.dev/net/http#RoundTripper), [go-redis](https://github.com/redis/go-redis/blob/master/universal.go), [otelhttp module](https://github.com/open-telemetry/opentelemetry-go-contrib/blob/main/instrumentation/net/http/otelhttp/go.mod) | Observe transport errors, not HTTP status; accept client interfaces; isolate optional dependency graphs. | A transport must close even a rejected request body. Returning headers does not mean body consumption has finished. |

Verified `AsType`, `WithoutCancel`, `Seq2`, `RoundTripper`, `testing` and
`testing/synctest` against Go 1.26.0 with `go doc`. As in
[package examples](https://pkg.go.dev/testing#hdr-Examples), use `// Output:`
only for deterministic output. The [review harness](_dx-harness/README.md)
compiles every example and runs the ones that are tests. The binding keeps the root from
[ADR-0003, Use native package roots](../../../.adr/0003-native-language-package-roots.md).
