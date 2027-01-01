# Channels, fan-out and lazy results

Go needs no Limitful collection API: a controller plus goroutines, channels
and `iter` covers fan-out, pipelines and lazy reads. Use channels to transfer
ownership, broadcast completion or feed consumers that run independently.
Use a blocking call when the producer needs one specific answer. The
difference is visible when a consumer stops.

## Fan out over many inputs

`limitful.Map` is the Go counterpart of Python's `controller.map` and Rust's
`buffer_unordered` over `controller.run`: it runs one function over an input
stream of any length through a gate, with a fixed number of calls
outstanding, and yields results as they complete
([GO-015](decisions.md#go-015-what-should-carry-many-results)). The input is
an `iter.Seq`, so a database cursor, a file scanner or `slices.Values(ids)`
all fit, and nothing is read ahead of the workers.

<!-- dx: fragment -->
```go
func Map[I, O any](ctx context.Context, c Controller, workers int,
	inputs iter.Seq[I], fn func(context.Context, I) (O, error)) iter.Seq[MapResult[I, O]]

type MapResult[I, O any] struct {
	Input I
	Value O
	Err   error
}
```

- **Bounded.** At most `workers` calls are submitted at once, and memory is
  constant however many inputs there are: `workers` goroutines and two
  unbuffered channels, no result slice. `workers < 1` panics, like
  `make(chan T, -1)`, because it is a programming error.
- **Every input is accounted for.** Each input yields exactly one
  `MapResult` unless the loop stops early. Calls the context cancels are
  still reported, as `ErrCancelled` results.
- **Early exit cleans up.** Breaking out of the loop (or returning from it)
  stops feeding, cancels every outstanding call, queued or running, and waits
  for those calls before the `for` statement finishes. A function that ignores
  its context [can outlive its call](controller.md#who-stops-what); the
  controller's `Close` waits for it.
- **Completion order.** Carry an index in `I` when you need input order.
- **Bounded by you, not the gate.** `workers` bounds this loop's
  submissions; other callers share the gate. Keep `workers` at or below the
  controller's concurrency plus `WithMaxQueued` if this loop alone must never
  see `ErrQueueFull`.

Reprice a whole catalog export through the shared pricing gate, saving as
results arrive and reporting every SKU that failed:

```go
package examples

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/MatanelGordon/Limitful/go"
)

func Reprice(ctx context.Context, pricing limitful.Controller, skus iter.Seq[string], quote func(context.Context, string) (int, error), save func(string, int) error) error {
	var failed []error
	for r := range limitful.Map(ctx, pricing, 16, skus, quote) {
		if r.Err != nil {
			failed = append(failed, fmt.Errorf("sku %s: %w", r.Input, r.Err))
			continue
		}
		if err := save(r.Input, r.Value); err != nil {
			return fmt.Errorf("save sku %s: %w", r.Input, err) // Map cancels the other quotes first
		}
	}
	return errors.Join(failed...)
}
```

How it works, in case you need a variant (ordered results, a different
result type): a feeder goroutine ranges over `inputs` and sends on an
unbuffered channel until a `stop` channel closes; `workers` goroutines call
the wrapped function and send each result unless `stop` closed; a closer
waits for the workers and closes the results channel; and a deferred step in
the iterator closes `stop`, cancels the context and drains the results
channel, which is what makes early exit wait. For lazy, one-at-a-time reads
that stop at the first match, use [`iter.Seq2`](#lazy-reads-with-iterseq2);
for error-only work with first-error cancellation, use
[errgroup](integrations.md).

## Why a buffered channel isn't the controller queue

Try this experiment with a three-item backlog. After cancelling the middle
item, the sender would like to admit a replacement. The channel is still full.
The owner drains and reports every outcome here; abandoning the channel
would be a silent loss.

```go
package examples

import (
	"context"
	"fmt"
)

func Example_queue() {
	middle, cancel := context.WithCancel(context.Background())
	queue := make(chan context.Context, 3)
	queue <- context.Background()
	queue <- middle
	queue <- context.Background()
	cancel()
	select {
	case queue <- context.Background():
		fmt.Println("accepted")
	default:
		fmt.Println("still full")
	}
	close(queue)
	for job := range queue {
		fmt.Println(job.Err())
	}
	// Output:
	// still full
	// <nil>
	// context canceled
	// <nil>
}
```

Checking cancellation on receive can prevent execution but doesn't restore
capacity immediately (INV-7). `cap` doesn't count goroutines waiting to send
(D-179). Replacing the channel to resize leaves old senders behind. A
single-owner goroutine **can** implement the contract with a removable
list, bounded admission, acknowledgments and per-waiter wake-ups, but now
the list and protocol, not the channel, implement the queue. See the
[cancellation test](testing.md) for the controller counterpart.

## A finite results stream

When a short page of results must be handed to another goroutine as a
channel, a buffered channel with one slot per input needs no `Map` loop in
the consumer. Use four producers for a **bounded page** of catalog IDs. `Wrap` applies the
shared budget across pages. Each input has an output slot and an explicit
error, so a consumer stopping early cannot strand a sender. The coordinator
alone closes `out`. Don't mutate `ids` before the stream ends.

```go
package examples

import (
	"context"
	"sync"

	"github.com/MatanelGordon/Limitful/go"
)

type Price struct {
	ID    string
	Cents int
	Err   error
}

func prices(ctx context.Context, c limitful.Controller, ids []string, read func(context.Context, string) (int, error)) <-chan Price {
	out := make(chan Price, len(ids))
	lookup := limitful.Wrap(c, read)
	var wg sync.WaitGroup
	for shard := range 4 {
		wg.Go(func() {
			for i := shard; i < len(ids); i += 4 {
				n, err := lookup(ctx, ids[i])
				out <- Price{ids[i], n, err}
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

Read the entire stream to account for every job. On early exit cancel the
producer context **and drain** before closing the gate. Memory is proportional to page size, not just producer count.

## A pipeline with constant buffering

For an open-ended stream, let the upstream owner close its input. This
blocking stage joins four consumers and calls a concurrency-safe reporting
function for **every received item**. The producer must observe cancellation,
stop sending and close `in`; the receiver drains already-sent input. Slow
reporting propagates backpressure without holding a controller slot.

```go
package examples

import (
	"context"
	"sync"

	"github.com/MatanelGordon/Limitful/go"
)

func stage(ctx context.Context, c limitful.Controller, in <-chan string, save func(context.Context, string) error, report func(string, error)) {
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for id := range in {
				err := c.Do(ctx, func(work context.Context) error { return save(work, id) })
				report(id, err)
			}
		})
	}
	wg.Wait()
}
```

Before `Do`, the application's input buffer is **not** Limitful's removable
queue. Keep it unbuffered if cancellation must be visible at admission.
For finite error-only work compare [errgroup and conc](integrations.md).

## Lazy reads with iter.Seq2

When a search can stop at the first match, don't prefetch. Each iteration
performs one blocking call. Breaking returns `false` to `yield`; no other
job has been submitted and no pump needs to be stopped.

```go
package examples

import (
	"context"
	"errors"
	"iter"

	"github.com/MatanelGordon/Limitful/go"
)

func offers(ctx context.Context, c limitful.Controller, ids []string, read func(context.Context, string) (int, error)) iter.Seq2[int, error] {
	lookup := limitful.Wrap(c, read)
	return func(yield func(int, error) bool) {
		for _, id := range ids {
			n, err := lookup(ctx, id)
			if !yield(n, err) || err != nil {
				return
			}
		}
	}
}

func affordable(seq iter.Seq2[int, error], budget int) (int, error) {
	for price, err := range seq {
		if err != nil {
			return 0, err
		}
		if price <= budget {
			return price, nil
		}
	}
	return 0, errors.New("no affordable offer")
}
```

## Completion is a broadcast

`Done()` is closed when shutdown has finished, so any number of goroutines
can `select` on it. For a fixed grace period you need none of this:
configure [`WithGracefulShutdownPeriod`](controller.md#shutdown) and call
`Close(Drain)`. When the host decides at run time, run the blocking `Close` in a
goroutine and wait on `Done()` and the host's own signal. If the signal wins,
`Close(CancelPending)` escalates the drain: queued jobs and the contexts of
running ones are cancelled, and the call returns when their functions have
([GO-008](decisions.md#go-008-how-does-shutdown-join)).

```go
package examples

import (
	"context"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/MatanelGordon/Limitful/go"
)

// serveUntilSignal drains on SIGTERM and, when the host's grace context
// expires first, cancels every job and waits for the running functions.
func serveUntilSignal(grace func() (context.Context, context.CancelFunc), c *limitful.RateController, log *slog.Logger) {
	sig, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	<-sig.Done()
	go c.Close(limitful.Drain)
	ctx, cancel := grace()
	defer cancel()
	select {
	case <-c.Done():
		log.Info("drained")
	case <-ctx.Done():
		s := c.Snapshot()
		log.Warn("grace period over, cancelling", "in_flight", s.InFlight, "queued", s.Queued)
		c.Close(limitful.CancelPending)
	}
}
```

Never call `Close` from inside a gated job: it would wait for itself.

For channel versus blocking designs with code on both sides see
[events](observability.md), [workers](decisions.md#go-011-does-go-need-parallelworkers),
[batch receipts](decisions.md#go-012-how-should-batching-reply),
[byte limits](decisions.md#go-013-is-weighted-batching-just-an-option),
[probe readings](decisions.md#go-014-should-probe-stream-readings) and
[fan-out](decisions.md#go-015-what-should-carry-many-results).
