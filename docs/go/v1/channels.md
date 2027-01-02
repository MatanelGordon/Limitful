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

- **Bounded.** At most `workers` calls are outstanding, and at most `workers`
  inputs are in memory, however many there are and however slow the loop is:
  an input is read only when a worker is free, and a worker is free again once
  the loop has taken its result. `workers < 1` panics, like
  `make(chan T, -1)`, because it is a programming error.
- **Every input is accounted for.** Each input that is read yields exactly one
  `MapResult` unless the loop stops early. When the context ends, the
  remaining inputs are still read and reported as `ErrCancelled`, so a partial
  run cannot look complete. Break out of the loop if the input has no end.
  If the input itself panics, one last result with a zero `Input` reports it as
  `ErrContractViolation`.
- **Early exit cleans up.** Breaking out of the loop (or returning from it)
  cancels every outstanding call, queued or running. The `for` statement
  finishes once those calls have returned and the input sequence has stopped.
  An input that can wait needs [one more step](#map-an-input-that-can-wait).
  A function that ignores its context
  [can outlive its call](controller.md#who-stops-what); the controller's
  `Close` waits for it.
- **Completion order.** Calls are not submitted strictly in input order
  either. Carry an index in `I` when you need it.
- **Bounded by you, not the gate.** `workers` bounds this loop's
  submissions; other callers share the gate. Keep `workers` at or below the
  controller's concurrency plus `WithMaxQueued` if this loop alone must never
  see `ErrQueueFull`.
- **No nesting on one gate.** `fn` must not use the same controller again, for
  a nested `Map` or any other call. Once the outer calls hold every slot, the
  inner ones wait for them forever.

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

### Map an input that can wait

`Map` reads the input on another goroutine and cannot interrupt it. So an input
that may wait, such as a channel, has to return by itself when a context ends.
Give that context to `Map` too, and **cancel it before you leave the loop**. A
deferred cancel is too late: it runs after the loop has ended, and the loop is
waiting for the input.

```go
package examples

import (
	"context"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func Example_firstLargeOrder() {
	c, err := limitful.NewRateController(2)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer c.Close(limitful.Drain)

	orders := make(chan int, 2) // never closed
	orders <- 20
	orders <- 150

	ctx, stop := context.WithCancel(context.Background())
	defer stop() // for the other ways out of this function
	incoming := func(yield func(int) bool) {
		for {
			select {
			case order := <-orders:
				if !yield(order) {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}
	isLarge := func(_ context.Context, order int) (bool, error) { return order > 100, nil }
	for r := range limitful.Map(ctx, c, 2, incoming, isLarge) {
		if r.Err != nil || r.Value {
			fmt.Println("stopped at", r.Input, r.Err)
			stop() // before leaving the loop
			break
		}
	}
	// Output: stopped at 150 <nil>
}
```

A panic in the loop body skips that `stop()`, so the program hangs until the
input returns. Recover inside the body if it can panic.

### Write a variant

How it works, in case you need a variant (ordered results, a different
result type): one goroutine ranges over `inputs`. Before each read it takes
one of `workers` places, and for each input it starts a goroutine that makes
the call, sends the result and then gives the place back. Once the input has
ended and every call has returned, it closes the results channel. A deferred
step in the iterator cancels the context and drains that channel, which is
what makes early exit wait. For lazy, one-at-a-time reads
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
can `select` on it while one of them is blocked in `Close`
([GO-008](decisions.md#go-008-how-does-shutdown-join)).

### Shut down on a process signal

| Signal | Do |
| --- | --- |
| SIGTERM: a deploy or a stop | `Close(Drain)`, with a [grace period](controller.md#shutdown) shorter than the host's own kill timeout |
| SIGINT: Ctrl+C | `Close(Drain)`; a second press is `Close(CancelPending)` |
| SIGABRT | Nothing. It cannot be relied on |

`Close` blocks, so the drain gets its own goroutine and the signal loop stays
free for the second press.

<!-- dx: test signal -->
```go
package examples

import (
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func newGate() (*limitful.RateController, error) {
	// The host kills the process 30 s after SIGTERM.
	return limitful.NewRateController(8, limitful.WithGracefulShutdownPeriod(20*time.Second))
}

// serveUntilSignal returns when the gate has shut down after a signal.
func serveUntilSignal(c *limitful.RateController, log *slog.Logger) {
	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)
	log.Info("draining", "signal", <-signals)
	go c.Close(limitful.Drain)
	for {
		select {
		case <-c.Done():
			return
		case s := <-signals:
			if s != os.Interrupt {
				continue // the host repeats itself; already draining
			}
			signal.Stop(signals) // a third press ends the process
			log.Warn("cancelling", "in_flight", c.Snapshot().InFlight, "queued", c.Snapshot().Queued)
			c.Close(limitful.CancelPending)
			return
		}
	}
}
```

**What the second press does.** It cancels the queue at once. The grace period
belongs to the controller, not to a signal, so running work still has what is
left of it, counted from the **first** `Close`: a second press after 5 of the 20
seconds leaves it up to 15 more. If a second press must stop running work
immediately, do not set the period; start your own timer at the first signal and
let it call `Close(CancelPending)` too.

Never call `Close` from inside a gated job: it would wait for itself.

For channel versus blocking designs with code on both sides see
[events](observability.md), [workers](decisions.md#go-011-does-go-need-parallelworkers),
[batch receipts](decisions.md#go-012-how-should-batching-reply),
[byte limits](decisions.md#go-013-is-weighted-batching-just-an-option),
[probe readings](decisions.md#go-014-should-probe-stream-readings) and
[fan-out](decisions.md#go-015-what-should-carry-many-results).
