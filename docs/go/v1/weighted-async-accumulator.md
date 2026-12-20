# WeightedAsyncAccumulator

## Quick start

Batch by payload bytes, not message count. Reject an oversized item for a hard broker
limit; include any framing overhead in the weight. The over-max policy, the
partial-batch interval and the queue bound are required while their portable
defaults are [Undecided](../../utilities/weighted-async-accumulator.md#open-items)
([GO-004](decisions.md#go-004-how-are-settings-validated)).

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func uploads(send func(context.Context, [][]byte) ([]limitful.Outcome[int], error)) (*limitful.WeightedAsyncAccumulator[[]byte, int], error) {
	size := func(p []byte) int { return len(p) }
	return limitful.NewWeightedAsyncAccumulator(send, 4096, size, limitful.WithOverMax(limitful.OverMaxReject),
		limitful.WithAccumulationInterval(5*time.Millisecond), limitful.WithMaxQueued(500))
}
```

## How it behaves

[Weight](../../utilities/weighted-async-accumulator.md) is computed once at
insertion. If the next item would overflow, seal the current batch **before**
adding it. Carry it forward; no drop, overshoot or reweighing. A [channel
loop](decisions.md#go-013-is-weighted-batching-just-an-option) can enforce
the byte arithmetic, but not the [receipt and compensation contract](async-accumulator.md)
by itself. `Submit` and the non-blocking `Enqueue` work exactly as on the
[unweighted accumulator](async-accumulator.md#how-it-behaves); a single
producer uses `Enqueue` so batches can fill to the weight limit.

## Recipes

### Enforce a model token budget

Inject the actual model tokenizer, not string length. A single prompt above
the model's context limit must never reach it.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func embeddings(encode func(context.Context, []string) ([]limitful.Outcome[[]float32], error), tokens func(string) int) (*limitful.WeightedAsyncAccumulator[string, []float32], error) {
	return limitful.NewWeightedAsyncAccumulator(encode, 8000, tokens, limitful.WithOverMax(limitful.OverMaxReject),
		limitful.WithAccumulationInterval(50*time.Millisecond), limitful.WithMaxQueued(256))
}
```

### Allow a single large file

Run an oversized item alone only for a soft efficiency target. The receiver must be
able to process a file larger than the target by itself.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

type file struct {
	Path  string
	Bytes int
}

func archive(store func(context.Context, []file) ([]limitful.Outcome[string], error)) (*limitful.WeightedAsyncAccumulator[file, string], error) {
	return limitful.NewWeightedAsyncAccumulator(store, 1<<20,
		func(f file) int { return f.Bytes }, limitful.WithOverMax(limitful.OverMaxRunAlone),
		limitful.WithAccumulationInterval(time.Second), limitful.WithMaxQueued(64))
}
```

### Separate the queue bound from the byte bound

The weight limit applies to one batch, not to all retained payloads. Copy
caller-owned buffers before handing them to a shared operation.

```go
package examples

import (
	"bytes"
	"context"

	"github.com/MatanelGordon/Limitful/go"
)

func sendFrame(ctx context.Context, a *limitful.WeightedAsyncAccumulator[[]byte, int], buf []byte) (int, error) {
	return a.Submit(ctx, bytes.Clone(buf))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `batch` | `func(context.Context, []I) ([]Outcome[O], error)` | required | Same positional contract |
| Constructor options | `...WeightedOption` | none | For typed hooks use `NewWeightedAsyncAccumulatorWith(batch, maxBatchWeight, weight, BatchOptions[I,O], options...)` |
| `maxBatchWeight` | `int` | required | Positive maximum |
| `weight` | `func(I) int` | required | Pure insertion cost |
| `WithOverMax` | `OverMaxPolicy` | **required** while [Undecided](../../utilities/weighted-async-accumulator.md#open-items) | `OverMaxReject` refuses an item heavier than the limit with `ErrInvalidWeight`; `OverMaxRunAlone` runs it alone as its own batch. TypeScript's `reject` and `run-alone` ([GO-013](decisions.md#go-013-is-weighted-batching-just-an-option)) |
| `WithMaxBatchSize` | `int` | [Undecided](../../utilities/weighted-async-accumulator.md#open-items); unset means weight only | Optional count bound; whichever binds first closes the batch |
| `WithAccumulationInterval`, `WithMaxQueued` | `time.Duration`, `int` | **required** while [Undecided](../../utilities/async-accumulator.md#defaults) | Partial flush and finite backlog, as unweighted |
| Other batch options | [shared types](async-accumulator.md#options-and-defaults) | same as unweighted | Timers, controller, compensation, `WithClock` and `WithObserver` |

## Errors and outcomes

Handle an over-max refusal before considering a different upload route. Supply
positive, representable weights; zero, negative and panicking weight policies
remain [Undecided](../../utilities/weighted-async-accumulator.md#open-items).

```go
package examples

import (
	"errors"
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

func explainUpload(err error) error {
	if e, ok := err.(*limitful.Error); ok {
		switch {
		case errors.Is(e, limitful.ErrInvalidWeight):
			return fmt.Errorf("split payload before submission: %w", e)
		case errors.Is(e, limitful.ErrContractViolation):
			return fmt.Errorf("check upload receipts: %w", e)
		}
	}
	return err
}
```

## Cancellation and deadlines

Remove cancelled pending items and their weight. A running item's
cancellation settles only that caller; batch timeout does not free a live
slot. [Instance cancellation and compensation](async-accumulator.md#cancellation-and-deadlines)
are unchanged. The owner closes with `Drain` or `CancelPending`.

## Composition

`WithController` counts physical batches. Retry idempotent gated writes
outside each gate, not during a held slot. Weight is not throughput cost:
spending one credit per invocation does not debit 8000 tokens. Here the
encoder is idempotent and the gate is deliberately inside the retry loop.

```go
package examples

import (
	"context"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func frames(c limitful.Controller, encode func(context.Context, []string) ([]limitful.Outcome[int], error)) (*limitful.WeightedAsyncAccumulator[string, int], error) {
	batch := func(ctx context.Context, rows []string) ([]limitful.Outcome[int], error) {
		return limitful.Retry(ctx, func(a context.Context) ([]limitful.Outcome[int], error) {
			return limitful.Call(a, c, func(work context.Context) ([]limitful.Outcome[int], error) {
				return encode(work, rows)
			})
		}, limitful.WithAttempts(2), limitful.WithDelay(time.Second))
	}
	return limitful.NewWeightedAsyncAccumulator(batch, 4096, func(s string) int { return len(s) },
		limitful.WithOverMax(limitful.OverMaxReject), limitful.WithAccumulationInterval(10*time.Millisecond),
		limitful.WithMaxQueued(500))
}
```

## Observability

`Snapshot().QueuedWeight` is pending weight. `BatchExceeded` identifies a
carry-over; `MaxBatch` reports size and weight. Neither indicates data loss.

## Testing

A single oversized file under `OverMaxReject` is refused without waiting for the
batch interval or invoking the uploader.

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

func TestRejectOversized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		send := func(context.Context, []string) ([]limitful.Outcome[int], error) {
			t.Error("unexpected upload")
			return nil, errors.New("oversized upload")
		}
		a, err := limitful.NewWeightedAsyncAccumulator(send, 3,
			func(s string) int { return len(s) }, limitful.WithOverMax(limitful.OverMaxReject),
			limitful.WithAccumulationInterval(time.Minute), limitful.WithMaxQueued(4))
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close(limitful.Drain)
		start := time.Now()
		if _, err := a.Submit(t.Context(), "four"); !errors.Is(err, limitful.ErrInvalidWeight) || time.Since(start) != 0 {
			t.Fatalf("expected immediate rejection: %v", err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Reject or run-alone object | Surface open | [Typed constructor and explicit over-max policy](decisions.md#go-013-is-weighted-batching-just-an-option) |
