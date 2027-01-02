# AdaptiveCapacityPolicy

## Quick start

Adaptation is off until requested. With a policy attached, **the number you
give a controller is its hard ceiling**, and the policy chooses the limit in
force below it ([D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings)).
This gate normally allows 100 uploads per minute and up to 120 under sustained
demand.

```go
package examples

import (
	"log/slog"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func uploads(log *slog.Logger) (*limitful.ThroughputController, error) {
	c, err := limitful.NewThroughputController(120, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(200), limitful.WithAdaptive(limitful.DefaultOverclockPolicy(100)))
	if err != nil {
		return nil, err
	}
	for _, w := range c.Warnings() {
		log.Warn("upload gate settings", "setting", w.Setting, "problem", w.Message)
	}
	return c, nil
}
```

`DefaultOverclockPolicy(nominal)` states only the normal value. It rises to the
ceiling when demand lasts, for at most a minute at a time.

## How it behaves

`AdaptiveCapacityPolicy` is an interface with two methods, both pure:

| Method | Called | Returns |
| --- | --- | --- |
| `Propose(Observation) CapacityProposal` | At each evaluation | The limit the policy wants now |
| `Check(ceiling int) []ConfigWarning` | Once, by the constructor | Settings that make no sense for this ceiling |

The [controller validates and clamps](../../utilities/adaptive-capacity-policy.md)
every proposal outside scheduling locks, so no policy can raise the ceiling.
Quota and other gates still win. These rules hold for every policy:

- It is asked **once per second**, and only while there is work or the limit is
  still settling.
- A lower target applies **at once**. A higher one applies after **ten
  evaluations in a row** have asked for more.
- No target above `Nominal` is followed while the `WithSafety` reading is unsafe
  or stale, or after an outcome that could not be classified.

`DefaultOverclockPolicy` adds the decision, and a limit on its length:

| Step | Condition |
| --- | --- |
| Enter | Jobs wait although at least 90% of the limit is in use, for ten evaluations, and a job succeeded meanwhile |
| Leave | Less than 80% of nominal is in use, one `Throttled` or `Overloaded` outcome, or an unsafe or stale reading |
| At most | One minute above nominal, then a one-minute cooldown |

With any other policy `Nominal` equals the ceiling, so there is no overclock
to limit. The numbers are fixed, not options, while the shared design leaves
them [open](../../utilities/adaptive-capacity-policy.md#open-items).

A setup that can run but makes no sense is a warning, not an error: with a
nominal of 120 and a ceiling of 100 there is no room to overclock, and the gate
runs at 100. Every controller has `Warnings() []ConfigWarning`, which
returns what the check found. Limitful does not log it, so read it at startup.
A nominal of zero or less is an error, `ErrInvalidConfig`.

A dynamic group adapts on its own: give the options to its
[`ConcurrencyGroup` or `ThroughputGroup`](dynamic-group-controller.md#options-and-defaults),
whose number is then the ceiling of that group.

Two combinations are not supported yet and return `ErrInvalidConfig`:
`WithAdaptive` on `ParallelWorkers`, and `WithAdaptive` together with
[`WithSynchronization`](synchronization-provider.md).

`Propose` receives one consistent sample, not a live statistics handle:

| `Observation` fields | Type and unit |
| --- | --- |
| `Nominal`, `Effective`, `Minimum`, `Maximum` | `int`, slots, workers or credits per configured period |
| `Queued`, `Throttled`, `Overloaded` | `int`, pending jobs now and classified counts during the sample. Jobs that started before the last reduction are not counted, so one burst lowers the limit once |
| `Utilization`, `Throughput` | `float64`, share of `Effective` in use now and jobs completed per second, without `CallerError` and `Ignore` outcomes |
| `Interval` | `time.Duration`, sample length |
| `Safe`, `Fresh` | `bool`, cached safety and validity flags |

`Nominal` is the value given to `DefaultOverclockPolicy`, and the controller's
own number with any other policy. Return
`CapacityProposal{Target: int, Reason: string}` in the owner's units.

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

### Write a policy as a function

`AdaptiveCapacityFunc` adapts a function that has nothing to warn about. The
classifier records what a failure means; the policy proposes a limit. Neither
changes what the caller receives.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
)

func payments(classify func(error) limitful.OutcomeClass) (*limitful.RateController, error) {
	protect := limitful.AdaptiveCapacityFunc(func(o limitful.Observation) limitful.CapacityProposal {
		if o.Throttled > 0 {
			return limitful.CapacityProposal{Target: max(o.Minimum, o.Effective/2), Reason: "pressure"}
		}
		return limitful.CapacityProposal{Target: o.Nominal, Reason: "normal"}
	})
	return limitful.NewRateController(12, limitful.WithMaxQueued(240),
		limitful.WithAdaptive(protect), limitful.WithClassify(classify))
}
```

### Write a policy that checks its own settings

Implement the interface when the policy has numbers that can contradict the
controller's. `Setting` names what to fix; `Message` says what happens instead.

```go
package examples

import (
	"fmt"

	"github.com/MatanelGordon/Limitful/go"
)

// nightly allows more work while the shop is closed.
type nightly struct {
	day    int
	closed func() bool
}

func (p nightly) Propose(o limitful.Observation) limitful.CapacityProposal {
	if p.closed() {
		return limitful.CapacityProposal{Target: o.Maximum, Reason: "night"}
	}
	return limitful.CapacityProposal{Target: p.day, Reason: "day"}
}

func (p nightly) Check(ceiling int) []limitful.ConfigWarning {
	if p.day < ceiling {
		return nil
	}
	return []limitful.ConfigWarning{{
		Setting: "nightly.day",
		Message: fmt.Sprintf("%d is not below the limit %d, so nights are no faster", p.day, ceiling),
	}}
}
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `WithAdaptive` | `AdaptiveCapacityPolicy` | absent | The controller's own number stays the hard ceiling |
| `DefaultOverclockPolicy` | `nominal int` | — | The shipped policy; jumps from nominal to the ceiling and back, [by these rules](#how-it-behaves) |
| `WithClassify` | `func(error) OutcomeClass` | no inferred pressure | `Success`, `Throttled`, `Overloaded`, `TransientFailure`, `CallerError`, `Ignore` |
| `WithSafety` | `func() (safe, fresh bool)` | absent | Cached safe and fresh flags, never remote I/O |

## Errors and outcomes

Invalid settings are refused at construction. A target outside the bounds is
clamped. A policy, classifier or safety function that panics is reported as
`Failed` and ends an overclock; it never changes a job's result. Translate absence to an unsafe reading explicitly.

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
capacity.
Here stale health prevents or ends an overclock even when demand is high.

```go
package examples

import (
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

func guarded(p *limitful.Probe[bool]) (*limitful.ThroughputController, error) {
	return limitful.NewThroughputController(120, time.Minute, limitful.SlidingWindow(),
		limitful.WithMaxQueued(200), limitful.WithAdaptive(limitful.DefaultOverclockPolicy(100)),
		limitful.WithSafety(func() (bool, bool) {
			s := p.Snapshot()
			return s.HasValue && s.Value, s.HasValue && s.IsFresh
		}))
}
```

## Observability

The owner publishes `CapacityChanged` and `CapacityRejected`. Read its
`Snapshot().Nominal`, `.Effective`, `.Minimum`, `.Maximum` and `.Reason`.

| Who decided | `Reason` |
| --- | --- |
| `DefaultOverclockPolicy` | `sustained-demand`, `demand-fell`, `throttled`, `overloaded`, `unsafe`, `stale` |
| The controller, when it lowers the limit | `expired`, `unsafe`, `stale`, `safety-failed`, `policy-failed`, `classifier-failed`, `shutdown` |
| The controller, when it refuses a target | `not-sustained`, `no-success`, `cooling-down`, `above-ceiling`, `below-minimum`, or the reason for doubt |

Your own policy adds its codes; an empty one becomes `custom`. Keep them few
and fixed, never input strings or raw error messages.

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
		c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1), limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(func(limitful.Observation) limitful.CapacityProposal {
			return limitful.CapacityProposal{Target: 20, Reason: "demand"}
		})))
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
| Proposal union | Function injection convention | [Interface with a check, or an adapted function](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings) |
