# Limitful for Go

Limitful decides when your functions may run: at most so many at a time, or so many
per second, with a bounded queue for the rest. It also batches, retries, measures and
runs workers, and reports every outcome as an ordinary Go error.

## Install

You need Go 1.26 or newer. The module depends only on the standard library. No
version is published yet. From the first release on:

```sh
go get github.com/MatanelGordon/Limitful/go
```

The import path ends in `go`, and the package is called `limitful`.

## First example

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func main() {
	// At most two calls run at once. Up to 100 more wait for their turn.
	users, err := limitful.NewRateController(2, limitful.WithMaxQueued(100))
	if err != nil {
		log.Fatal(err)
	}
	defer users.Close(limitful.Drain)

	// loadUser takes and returns what the function in it does, within the limit.
	loadUser := limitful.Wrap(users, func(ctx context.Context, id int) (string, error) {
		return fmt.Sprint("user ", id), ctx.Err() // your request goes here, with this ctx
	})

	names := make([]string, 5)
	var requests sync.WaitGroup
	for id := range names {
		requests.Go(func() {
			name, err := loadUser(context.Background(), id)
			if errors.Is(err, limitful.ErrQueueFull) {
				name = "busy, try again later"
			} else if err != nil {
				name = err.Error()
			}
			names[id] = name
		})
	}
	requests.Wait()
	fmt.Printf("%q\n", names)
}
```

Create a controller once and share it: the limit covers everything that goes through the
same one. `Wrap` binds a function once. `Call` runs a function literal and returns its
value, and the method `Do` runs one that returns only an error.

Three longer examples, all in [example_test.go](example_test.go): an HTTP middleware, an
API client that retries within a rate, and a batch writer that shuts down without losing
a row.

## Which one do I need?

| You want | Use |
| --- | --- |
| At most N calls at a time | [`RateController`][rate] |
| At most N starts per second, or any other period | [`ThroughputController`][throughput] |
| A limit for each of a few known groups, such as plans | [`GroupedRateController`][grouped] |
| A limit for each tenant, API key or address | [`DynamicGroupController`][dynamic] |
| Another attempt after a failure | [`Retry`, `RetryDo`][retry] |
| Retries in the background, with nobody waiting | [`DeferredRetryQueue`][retry] |
| One bulk call for many single items | [`AsyncAccumulator`][batch] |
| Bulk calls bounded by bytes or tokens | [`WeightedAsyncAccumulator`][weighted] |
| One function for each of many inputs | [`Map`][map] |
| One call for several identical ones at the same time | [`WithShareJobBy`][share] |
| A loop on several workers, with a number that may change | [`ParallelWorkers`][workers] |
| A measured value that refreshes itself and knows its age | [`Probe`][probe] |
| A limit that follows the load, up to a fixed ceiling | [`WithAdaptive`][adaptive] |
| One limit for several processes | [`WithSynchronization`][sync] and the [redis module][redis] |

They combine. Put `Retry` around a controller, so that no slot is held between two
attempts.

## What to know

**Context.** Your function gets a context derived from the caller's. Pass that one on.
When the caller's ends, a queued job is removed and never runs, a running one has its
context cancelled, and the caller gets `ErrCancelled` at once.

**Your function runs on a goroutine of its own**, and `Do` blocks until the outcome is
known. After a cancellation the function may still be running, and keeps its slot. So
after an error, do not read variables that it writes. `Call` and `Wrap` hand the value
over safely. A panic becomes an error.

**Shutdown.** Whoever creates a controller closes it, users before what they use. `Close`
blocks until every function has returned. `Drain` runs what is queued first, and
`CancelPending` cancels it. `WithGracefulShutdownPeriod` bounds the wait for functions
that heed their context. Limitful never listens for signals. Your program does, for
example with `signal.NotifyContext`:

```go
<-ctx.Done()                   // SIGTERM or Ctrl+C
writer.Close(limitful.Drain)   // writes every row that it has accepted
database.Close(limitful.Drain) // the writer needed it until now
```

**Errors.** A failure of your own function is a `*TaskError`. A refusal, timeout or
cancellation by Limitful is an `*Error` with a category for `errors.Is` and the stage the
job had reached. Look for the `*TaskError` first: your function's error may wrap anything.

```go
func explain(err error) string {
	if task, ok := errors.AsType[*limitful.TaskError](err); ok {
		return "your function failed: " + task.Err.Error()
	}
	switch {
	case errors.Is(err, limitful.ErrQueueFull):
		return "too busy, try again later"
	case errors.Is(err, limitful.ErrClosed):
		return "shutting down"
	}
	return fmt.Sprint(err)
}
```

**Queues are bounded.** 1024 jobs may wait unless `WithMaxQueued` says otherwise, and the
next one is refused with `ErrQueueFull`. `WithOverflow(Wait)` and `WithMaxWaiting` let a
number of callers wait for room instead. With `WithSynchronization` more jobs can be queued
while the shared scope is being asked about them, up to as many as can run at once (for a
rate, as can start at once). Queued jobs live in memory and do not survive
the process.

**Observing.** Limitful never logs. `WithObserver` calls your function for every event,
`Subscribe` gives a channel that drops and counts what you do not read in time, and
`Snapshot` returns the state now.

## Modules

Each adapter is a module of its own, so its dependencies reach only the programs that
use it. They are not published yet either.

| Import path | For |
| --- | --- |
| `github.com/MatanelGordon/Limitful/go/redis` | One limit for several processes, through go-redis ([README](redis/README.md)) |
| `github.com/MatanelGordon/Limitful/go/grpc` | gRPC interceptors ([README](grpc/README.md)) |
| `github.com/MatanelGordon/Limitful/go/opentelemetry` | Metrics and spans ([README](opentelemetry/README.md)) |
| `github.com/MatanelGordon/Limitful/go/prometheus` | Queue depth and running jobs as gauges ([README](prometheus/README.md)) |

The core module also has the package `limitfultest`, with a clock that your tests can
move. Under `testing/synctest` you do not need it ([how to test][testing]).

## Run the tests

In this folder, and in the folder of each adapter:

```sh
go test ./...
go test -race ./...   # needs a C compiler
golangci-lint run ./...
```

## More

The [Go guide][guide] has a page for each utility, with its options, defaults and recipes.

[guide]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/README.md
[rate]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/rate-controller.md
[throughput]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/throughput-controller.md
[grouped]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/grouped-rate-controller.md
[dynamic]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/dynamic-group-controller.md
[retry]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/retry-decorator.md
[batch]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/async-accumulator.md
[weighted]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/weighted-async-accumulator.md
[map]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/channels.md#fan-out-over-many-inputs
[share]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/controller.md#share-one-job-between-identical-calls
[workers]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/parallel-workers.md
[probe]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/probe.md
[adaptive]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/adaptive-capacity-policy.md
[sync]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/synchronization-provider.md
[redis]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/redis-synchronization.md
[testing]: https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/testing.md
