# AsyncAccumulator

## Quick start

Adapt a bulk insert that returns one generated ID per row. The input and
output types are inferred from the function. The batch size and the
partial-batch interval are required parameters, because neither has a
portable default; the queue bound defaults to 1024
([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func invoices(insert func(context.Context, []string) ([]limitful.Outcome[int], error)) (*limitful.AsyncAccumulator[string, int], error) {
	return limitful.NewAsyncAccumulator(insert, 100, 10*time.Millisecond, limitful.WithMaxQueued(1000))
}
```

## How it behaves

`Submit(ctx, input) (O, error)` waits for **one** receipt, so a batch never
holds more rows than there are goroutines blocked in `Submit`: eight
submitters fill at most eight-row batches whatever `maxBatchSize` says.
When one goroutine owns the stream (a Kafka partition, a file reader), use
`Enqueue(ctx, input) (*Receipt[O], error)` instead. It returns as soon as the
row is admitted (a full queue still fails at once); the receipt's `Done()`
channel closes when the batch replies, and `Result()` then returns that
row's outcome. The `ctx` given to `Enqueue` keeps governing the row until it
settles, so cancelling it still removes a queued row. Dropping a receipt
discards the result, not the work. The first item after idle starts the
window. A full batch flushes early; while backlog remains, batches fire
consecutively. `Flush(ctx) error` is a manual barrier. A [channel chunker](decisions.md#go-012-how-should-batching-reply)
is enough for one-way writes but doesn't correlate results or remove cancelled
rows. See [batching and correlation](../../utilities/async-accumulator.md).

## Recipes

### Insert many rows in one database call

This PostgreSQL example accepts a driver that encodes `[]string` as `text[]`.
The query inserts a set, so every input gets a successful empty receipt on
commit. A statement error fails the whole batch.

```go
package examples

import (
	"context"
	"database/sql"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func tags(db *sql.DB, gate limitful.Controller) (*limitful.AsyncAccumulator[string, struct{}], error) {
	insert := func(ctx context.Context, names []string) ([]limitful.Outcome[struct{}], error) {
		_, err := db.ExecContext(ctx, "INSERT INTO tags(name) SELECT unnest($1::text[]) ON CONFLICT DO NOTHING", names)
		if err != nil {
			return nil, err
		}
		return make([]limitful.Outcome[struct{}], len(names)), nil
	}
	return limitful.NewAsyncAccumulator(insert, 100, 20*time.Millisecond, limitful.WithMaxQueued(500), limitful.WithController(gate))
}
```

### Bound producers and join before closing

For a finite import, keep at most 16 calls outstanding. Every failed row is
reported, not just the last one. This function borrows `a`; after it returns,
the creator calls `a.Close(limitful.Drain)`. For graceful shutdown stop reading
new rows first, without cancelling the context of accepted submissions.

```go
package examples

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/MatanelGordon/Limitful/go"
)

func importRows(ctx context.Context, a *limitful.AsyncAccumulator[string, int], rows []string) error {
	errs := make([]error, len(rows))
	var wg sync.WaitGroup
	for shard := range 16 {
		wg.Go(func() {
			for i := shard; i < len(rows); i += 16 {
				if _, err := a.Submit(ctx, rows[i]); err != nil {
					errs[i] = fmt.Errorf("row %d: %w", i, err)
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
```

### Drain a single input stream

A single reader calling `Submit` in a loop would send one-row batches.
`Enqueue` lets the one reader keep many rows outstanding, so batches fill to
`maxBatchSize`. The `window` channel bounds how many rows await a reply
(size it at or above the batch size) and applies backpressure when full.
One reporter goroutine reports every row, rejections included, in input
order. The upstream producer stops on its own shutdown signal and closes
`in`; it does not cancel `accepted` while draining. Close the accumulator
only after this function returns.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func ingest(accepted context.Context, a *limitful.AsyncAccumulator[string, int], in <-chan string, report func(string, int, error)) {
	type pending struct {
		row     string
		receipt *limitful.Receipt[int]
		err     error
	}
	window := make(chan pending, 500)
	reported := make(chan struct{})
	go func() {
		defer close(reported)
		for p := range window {
			if p.err != nil {
				report(p.row, 0, p.err)
				continue
			}
			id, err := p.receipt.Result()
			report(p.row, id, err)
		}
	}()
	for row := range in {
		r, err := a.Enqueue(accepted, row)
		window <- pending{row, r, err}
	}
	close(window)
	<-reported
}
```

### Match reordered results

Use unique keys when a directory returns users out of order. `Outcome[O]`
has `Value O`, `Err error` and `Key string` for keyed correlation. Set
`Key` on failed rows too. Items of one batch with the same key share the one
outcome that has it, or get one each, in order, if there are as many outcomes as
items. Iterate over requested addresses, not just found users.

```go
package examples

import (
	"context"
	"errors"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func directory(fetch func(context.Context, []string) (map[string]int, error)) (*limitful.AsyncAccumulator[string, int], error) {
	batch := func(ctx context.Context, emails []string) ([]limitful.Outcome[int], error) {
		users, err := fetch(ctx, emails)
		if err != nil {
			return nil, err
		}
		out := make([]limitful.Outcome[int], 0, len(emails))
		for _, email := range emails {
			id, ok := users[email]
			if !ok {
				out = append(out, limitful.Outcome[int]{Key: email, Err: errors.New("unknown user")})
				continue
			}
			out = append(out, limitful.Outcome[int]{Key: email, Value: id})
		}
		return out, nil
	}
	return limitful.NewAsyncAccumulatorWith(batch, 50, 5*time.Millisecond, limitful.BatchOptions[string, int]{
		InputKey: func(email string) string { return email },
	},
		limitful.WithMaxQueued(500))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `batch` | `func(context.Context, []I) ([]Outcome[O], error)` | required | One invocation per batch |
| Constructor options | `...AccumulatorOption` | none | Reusable non-generic settings |
| `NewAsyncAccumulatorWith` second argument | `BatchOptions[I,O]` | omitted on simple constructor | Typed hooks before reusable settings |
| `maxBatchSize` | `int` | required, positional | Finite items per batch. [How to size it](controller.md#sizing-the-bounds) |
| `interval` | `time.Duration` | required, positional | Partial flush after the first item of an idle window |
| `WithMaxQueued` | `int` | 1024 | Finite backlog ([GO-004](decisions.md#go-004-how-are-settings-validated)). A full queue starts a partial batch, so no batch exceeds this bound: raise it for larger ones |
| `WithMaxConcurrentBatches` | `int` | 1 | Parallel batch invocations |
| `WithOverflow`, `WithMaxWaiting` | `Overflow`, `int` | `Reject`, absent | Same [bounded waiting](controller.md#common-options-and-defaults) |
| `WithPreAdmissionTimeout`, `WithQueueWaitTimeout`, `WithItemExecutionTimeout`, `WithBatchExecutionTimeout` | `time.Duration` | absent | Independent stage signals |
| `WithGracefulShutdownPeriod` | `time.Duration` | none | Time a running batch gets to finish after the first `Close` |
| `BatchOptions.InputKey`, `WithLenient` | `func(I) string`, `bool` | positional, false | Reorder keyed results or tolerate a short positional prefix, never both |
| `WithController` | `Controller` | none | Borrowed batch gate |
| `BatchOptions.Compensate` | `func(context.Context, Compensation[I,O]) error` | none | Once per affected batch |
| `WithClock` | `Clock` | system | Window time |
| `WithSynchronization` | | | Refused with `ErrInvalidConfig`, because items cannot move between instances. To share a limit on batches, pass a synchronized controller to `WithController` |
| `WithObserver` | `func(Event)` | none | Synchronous, lossless [raw events](observability.md) for this owner |

## Errors and outcomes

An unexpected length, or a missing, unknown or surplus key, fails the **whole**
batch by default. Lenient positional mode delivers a short prefix and fails the
rest. Handle row failures separately from a malformed reply and queue pressure.

When the controller from `WithController` refuses a batch or times it out, each
item gets that `*Error` inside a `*TaskError`. So
`errors.Is(err, limitful.ErrQueueFull)` matches a full gate as well as a full
accumulator; the outer type tells which.

<!-- dx: test batch_receipt -->
```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func receipt(err error) error {
	switch e := err.(type) {
	case *limitful.TaskError:
		if refusal, ok := e.Err.(*limitful.Error); ok {
			return fmt.Errorf("stopped by the batch's controller: %w", refusal)
		}
		return fmt.Errorf("row or statement failed: %w", e)
	case *limitful.Error:
		if errors.Is(e, limitful.ErrContractViolation) {
			return fmt.Errorf("check result count and keys: %w", e)
		}
		if errors.Is(e, limitful.ErrQueueFull) {
			return fmt.Errorf("slow producer: %w", e)
		}
	}
	return err
}
```

## Cancellation and deadlines

Before start, remove the item. After start, caller cancellation or its item
timer settles **that caller immediately**, never the shared function. A batch
timeout settles all pending callers, but the function keeps its batch slot until it
returns, and its context stays alive. So bound the call itself, with
`context.WithTimeout` inside the function: one that hangs stops all later batches.
A batch never inherits one caller's context, because it works for all of them.
Never call `Flush` or `Close` from the batch function: each waits for that batch.
`Close(Drain)` flushes partial work; `Close(CancelPending)` also cancels running
batches' contexts and tells their callers. Both follow the
[shutdown table](controller.md#shutdown) and wait for compensation (D-187/188).

Compensate by durable application identity only if a write actually occurred.
`Compensation` supplies affected `Items []I`, available `Results []Outcome[O]`,
`Err error`, and `TimedOut` or `Cancelled` (bool) for a batch that its timeout
or a shutdown of the accumulator stopped. Reconcile after physical completion even
if the operation produced no result.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func reservations(save func(context.Context, []string) ([]limitful.Outcome[int], error), reconcile func(context.Context, []string) error) (*limitful.AsyncAccumulator[string, int], error) {
	return limitful.NewAsyncAccumulatorWith(save, 200, 20*time.Millisecond, limitful.BatchOptions[string, int]{
		Compensate: func(ctx context.Context, batch limitful.Compensation[string, int]) error {
			return reconcile(ctx, batch.Items)
		},
	},
		limitful.WithMaxQueued(2000))
}
```

## Composition

`WithMaxConcurrentBatches` bounds this accumulator's own batching workers.
Use `WithController` for a shared database budget **without retry**. For
retrying idempotent writes, omit `WithController` entirely: put the gate
inside [Retry](retry-decorator.md) so no slot is held during backoff. A
cancelled `c.Do` can return before its insert does, so if you also compensate,
[wait for the insert](controller.md#wait-for-the-function-when-it-uses-something-you-must-give-back).

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func upserts(c limitful.Controller, insert func(context.Context, []string) error) (*limitful.AsyncAccumulator[string, struct{}], error) {
	batch := func(ctx context.Context, rows []string) ([]limitful.Outcome[struct{}], error) {
		err := limitful.RetryDo(ctx, func(a context.Context) error {
			return c.Do(a, func(work context.Context) error { return insert(work, rows) })
		}, limitful.WithDelay(time.Second))
		if err != nil {
			return nil, err
		}
		return make([]limitful.Outcome[struct{}], len(rows)), nil
	}
	return limitful.NewAsyncAccumulator(batch, 100, 20*time.Millisecond, limitful.WithMaxQueued(1000))
}
```

## Observability

`Snapshot().BatchSize` and `.InFlightBatches` show batching pressure.
`MaxBatch`, `ItemComplete` and `CompensationError` are raw [events](observability.md);
compensation failure is event-only, never implicitly retried.

## Testing

One row cannot fill this batch. Virtual time advances to the partial flush.

```go
package examples

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func TestPartialInsert(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, err := limitful.NewAsyncAccumulator(func(ctx context.Context, rows []string) ([]limitful.Outcome[int], error) {
			return []limitful.Outcome[int]{{Value: len(rows)}}, nil
		}, 2, time.Minute,
			limitful.WithMaxQueued(10))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(limitful.Drain)
		start := time.Now()
		n, err := a.Submit(t.Context(), "tag")
		if err != nil || n != 1 || time.Since(start) != time.Minute {
			t.Fatalf("count=%d err=%v elapsed=%v", n, err, time.Since(start))
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Promise per item | Batch surface open | [Blocking Submit and typed slice](decisions.md#go-012-how-should-batching-reply) |
