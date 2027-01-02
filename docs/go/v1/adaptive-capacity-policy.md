# AdaptiveCapacityPolicy

## Quick start

Adaptation is off until requested. This pure policy asks a rate controller
to reduce its target when a caller has classified a throttle response.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func protect(s limitful.Observation) limitful.CapacityProposal {
	if s.Throttled > 0 {
		return limitful.CapacityProposal{Target: max(1, s.Nominal/2), Reason: "pressure"}
	}
	return limitful.CapacityProposal{Target: s.Nominal, Reason: "normal"}
}
```

## How it behaves

`AdaptiveCapacityPolicy` is `func(Observation) CapacityProposal`. The
[controller validates and clamps](../../utilities/adaptive-capacity-policy.md)
every result outside scheduling locks. Rate never exceeds N; workers never
exceed owner or worker bounds. Only throughput can exceed nominal, with
explicit consent and an absolute maximum. Quota and other gates still win.

The policy receives one consistent sample, not a live statistics handle:

| `Observation` fields | Type and unit |
| --- | --- |
| `Nominal`, `Effective`, `Minimum`, `Maximum` | `int`, slots, workers or credits per configured period |
| `Queued`, `Throttled`, `Overloaded` | `int`, pending jobs now and classified counts during the sample |
| `Utilization`, `Throughput` | `float64`, fraction of capacity used and completed units per second |
| `Interval` | `time.Duration`, sample length |
| `Safe`, `Fresh` | `bool`, cached safety and validity flags |

Return `CapacityProposal{Target: int, Reason: string}` in the owner's units.

## Recipes

### Classify domain errors, not strings

Classifiers receive a task outcome. Missing evidence is not pressure; a
malformed order is not a downstream overload. Cancellation bypasses classification.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
)

func classify(quota, invalid error) func(error) limitful.OutcomeClass {
	return func(err error) limitful.OutcomeClass {
		switch {
		case err == nil:
			return limitful.Success
		case errors.Is(err, quota):
			return limitful.Throttled
		case errors.Is(err, invalid):
			return limitful.CallerError
		default:
			return limitful.Ignore
		}
	}
}
```

### Inject an application policy

Supply the two functions independently. The classifier records meaning;
the policy proposes a target. Neither changes what the caller receives.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func payments(policy limitful.AdaptiveCapacityPolicy, classify func(error) limitful.OutcomeClass) (*limitful.RateController, error) {
	return limitful.NewRateController(12, limitful.WithMaxQueued(240),
		limitful.WithAdaptive(policy), limitful.WithClassify(classify))
}
```

### Allow bounded throughput headroom

Opt in twice: choose the preset and authorize at most 120 credits instead
of 100. The preset jumps to the maximum only after sustained utilization,
throughput and real demand. A single busy sample is insufficient.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func uploads() (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(100, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(200), limitful.WithAdaptive(limitful.DefaultOverclockPolicy()),
		limitful.WithOverclock(120))
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | absent | Pure proposal over normalized input |
| `WithClassify` | `func(error) OutcomeClass` | no inferred pressure | `Success`, `Throttled`, `Overloaded`, `TransientFailure`, `CallerError`, `Ignore` |
| `WithOverclock` | `int` | disabled | Throughput-only explicit absolute maximum |
| `WithSafety` | `func() (safe, fresh bool)` | absent | Cached safe and fresh flags, never remote I/O |
| Preset ramp | preset behavior | jump to maximum | No implicit overclock |
| Dwell, cooldown, stale limits and thresholds | durations and ratios | [Undecided](../../utilities/adaptive-capacity-policy.md#open-items) | Distinct enter/exit boundaries, hysteresis |

## Errors and outcomes

Reject invalid settings at construction. Invalid proposals, policy panics,
stale inputs or a safety veto return to nominal and emit diagnostics rather
than overriding a job result. Translate absence to an unsafe reading explicitly.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func safety(p *limitful.Probe[bool]) func() (bool, bool) {
	return func() (bool, bool) {
		s := p.Snapshot()
		return s.HasValue && s.Value, s.HasValue && s.IsFresh
	}
}
```

## Cancellation and deadlines

The policy is synchronous, has no lifetime to close and must not block.
Cancellation is not pressure. Changing the target never interrupts running
work or resets queue deadlines.

## Composition

Use `WithSafety(safety(p))` with a [Probe](probe.md). A retry predicate may
use the same domain classification, but a retryable blip need not lower
capacity. Keep [Retry](retry-decorator.md) outside the controlled call.
Here stale health prevents an increase even when there is plenty of demand.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func guarded(p *limitful.Probe[bool]) (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(100, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(200), limitful.WithAdaptive(limitful.DefaultOverclockPolicy()),
		limitful.WithOverclock(120),
		limitful.WithSafety(func() (bool, bool) {
			s := p.Snapshot()
			return s.HasValue && s.Value, s.HasValue && s.IsFresh
		}))
}
```

## Observability

The owner publishes `CapacityChanged` and `CapacityRejected`. Read its
`Snapshot().Nominal`, `.Effective`, `.Minimum`, `.Maximum` and `.Reason`.
Use bounded reason codes, never input strings or raw error messages.

## Testing

Set an impossible proposal and verify the controller still refuses a second
immediate start while its only slot is occupied. No wall-clock wait is needed.

```go
package examples

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/MatanelGordon/Limitful/go"
)

func TestHardCeiling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1), limitful.WithAdaptive(func(limitful.Observation) limitful.CapacityProposal {
			return limitful.CapacityProposal{Target: 20, Reason: "demand"}
		}))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close(limitful.Drain)
		err = c.Do(t.Context(), func(context.Context) error {
			if c.CanStartNow(limitful.JobOptions{}) {
				t.Error("second slot available")
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}
```

## Differences from TypeScript and C#

| TypeScript | C# | Go |
| --- | --- | --- |
| Proposal union | Function injection convention | [Pure function and value proposal](decisions.md#go-018-how-much-of-effect-translates) |
