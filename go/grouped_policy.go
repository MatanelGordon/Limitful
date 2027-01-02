package limitful

import (
	"errors"
	"fmt"
	"time"
)

// QueueBound is the largest number of jobs that may wait in one group's queue.
// Create it with [MaxQueued]; the zero value is refused.
type QueueBound struct{ n int }

var _ GroupOption = QueueBound{}

// MaxQueued bounds the queue of one group. [ConcurrencyGroup] and
// [ThroughputGroup] require it. For [NewGroup] it is an option with a default
// of 1024.
func MaxQueued(n int) QueueBound { return QueueBound{n: n} }

func (b QueueBound) groupOption() option {
	return option{"MaxQueued", positive(b.n), func(c *config) { c.maxQueued = b.n }}
}

// GroupConfig is the policy of one dynamic group. Create it with
// [ConcurrencyGroup] or [ThroughputGroup]; the zero value is refused. It may be
// used for any number of groups and controllers.
type GroupConfig struct {
	kind     groupKind
	limit    int
	per      time.Duration      // of a throughput group
	strategy ThroughputStrategy // of a throughput group
	// config is shared by every group with this policy and read-only. Its clock
	// is nil if the groups follow the one of their owner.
	config  *config
	plan    *adaptivePlan // nil without WithAdaptive
	problem error
}

// groupKind names what a group limits. The names appear as the Reason of a
// [GroupCreated] event.
type groupKind string

const (
	concurrencyGroup groupKind = "concurrency"
	throughputGroup  groupKind = "throughput"
)

// ConcurrencyGroup lets at most limit jobs of a group run at once, like a
// [RateController]. The queue bound has no default, because every active group
// may fill its queue.
//
// The options are those of [NewRateController] without the ones that belong to
// the owner of all groups: [WithGracefulShutdownPeriod] and [WithObserver].
// [WithMaxQueued] is refused too, in favor of maxQueued. A mistake is reported
// by the controller that is given the result.
//
// With [WithAdaptive] every group adapts on its own, below limit. See
// [NewDynamicGroupController] for what becomes of a limit that was lowered.
func ConcurrencyGroup(limit int, maxQueued QueueBound, options ...RateOption) GroupConfig {
	g := GroupConfig{kind: concurrencyGroup, limit: limit}
	g.config, g.problem = resolve(options, RateOption.rateOption)
	if g.problem == nil {
		g.problem = errors.Join(
			g.takeBound(maxQueued),
			refuseUnsupported(g.config),
			g.config.checkOverflow(),
			g.config.checkSampling(),
		)
	}
	if limit <= 0 {
		g.problem = errors.Join(invalid("limit", "must be positive, got %d", limit), g.problem)
	}
	g.planAdaptive()
	return g
}

// ThroughputGroup lets jobs of a group start at the rate of limit credits per
// period, counted as strategy says, like a [ThroughputController]. The queue
// bound has no default, because every active group may fill its queue. A rate
// does not bound the jobs that run at once; [WithGlobalConcurrency] does.
//
// The options are those of [NewThroughputController] without the ones that
// [ConcurrencyGroup] names. [ManualQuota] is refused, because nothing could
// refill it. A mistake is reported by the controller that is given the result.
//
// A key keeps its group while past starts still count against its limit, even
// beyond the idle time to live, so that no key gets a fresh allowance early.
func ThroughputGroup(limit int, per time.Duration, strategy ThroughputStrategy, maxQueued QueueBound, options ...ThroughputOption) GroupConfig {
	g := GroupConfig{kind: throughputGroup, limit: limit, per: per, strategy: strategy}
	g.config, g.problem = resolve(options, ThroughputOption.throughputOption)
	if g.problem == nil {
		g.problem = errors.Join(
			g.takeBound(maxQueued),
			refuseUnsupported(g.config),
			g.config.checkOverflow(),
			g.config.checkShared(),
		)
		if g.config.quota.kind == quotaManual {
			g.problem = errors.Join(g.problem, invalid("WithQuota", "ManualQuota cannot be refilled in a group"))
		}
	}
	g.planAdaptive()
	return g
}

// planAdaptive checks the policy of [WithAdaptive] once for all groups.
func (g *GroupConfig) planAdaptive() {
	if g.problem == nil {
		g.problem = g.config.checkAdaptive()
	}
	if g.problem == nil && g.limit > 0 {
		g.plan, g.problem = g.config.planAdaptive(g.limit)
	}
}

// takeBound applies the queue bound, leaves the choice of a clock to the owner
// if there is none, and refuses the options that contradict a group's place
// under an owner.
func (g *GroupConfig) takeBound(maxQueued QueueBound) error {
	var problems []error
	if problem := positive(maxQueued.n); problem != "" {
		problems = append(problems, invalid("MaxQueued", "%s", problem))
	}
	if g.config.has("WithMaxQueued") {
		problems = append(problems, invalid("WithMaxQueued", "contradicts the MaxQueued of the group"))
	}
	for _, name := range []string{"WithGracefulShutdownPeriod", "WithObserver"} {
		if g.config.has(name) {
			problems = append(problems, invalid(name, "belongs to the controller that owns the group"))
		}
	}
	g.config.maxQueued = maxQueued.n
	if !g.config.has("WithClock") {
		g.config.clock = nil
	}
	return errors.Join(problems...)
}

// newGate returns the unused capacity of a new group of owner, or what is wrong
// with g.
func (g GroupConfig) newGate(owner *config) (gate, error) {
	switch {
	case g.kind == "":
		return nil, errors.New("must come from ConcurrencyGroup or ThroughputGroup")
	case g.problem != nil:
		return nil, g.problem
	case g.kind == concurrencyGroup:
		return &slots{limit: g.limit}, nil
	}
	clock := g.config.clock
	if clock == nil {
		clock = owner.clock
	}
	return newThroughputGate(g.limit, g.per, g.strategy, g.config, clock.Now())
}

// refuseUnsupported refuses the options that a grouping controller and its
// groups cannot honour.
func refuseUnsupported(c *config) error {
	if c.has("WithSynchronization") {
		return invalid("WithSynchronization",
			"cannot be honoured by a grouping controller, which counts the jobs of its own process only; divide its limits among the processes")
	}
	return nil
}

// within says which setting a configuration error is about.
func within(setting string, err error) error {
	if refusal, ok := err.(*Error); ok { //nolint:errorlint // only the error itself, to say its category once
		err = refusal.Cause
	}
	return configError(fmt.Errorf("%s: %w", setting, err))
}
