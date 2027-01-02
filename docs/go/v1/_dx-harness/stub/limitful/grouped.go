package limitful

import (
	"context"
	"time"
)

// Group is one static lane (grouped-rate-controller.md). Build it with
// NewGroup (D-255).
type Group[I any] struct{ _ [0]func(I) }

func NewGroup[I any](name string, concurrency int, match func(I) bool, options ...GroupOption) Group[I] {
	panic("unimplemented")
}

// QueueBound is a labelled queue bound (D-265). It is a struct, so a bare
// number does not compile in its place.
type QueueBound struct{ _ [0]func() }

// MaxQueued is required by ConcurrencyGroup and ThroughputGroup and optional on
// NewGroup.
func MaxQueued(n int) QueueBound { panic("unimplemented") }

func (b QueueBound) groupOption() option { panic("unimplemented") }

var _ GroupOption = QueueBound{}

// GroupGate is the borrowed view returned by For.
type GroupGate struct{}

func (g *GroupGate) Do(ctx context.Context, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (g *GroupGate) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	panic("unimplemented")
}

// GroupedRateController routes by predicate.
type GroupedRateController[I any] struct{}

func NewGroupedRateController[I any](groups []Group[I], options ...GroupedOption) (*GroupedRateController[I], error) {
	panic("unimplemented")
}

func (c *GroupedRateController[I]) For(input I) *GroupGate             { panic("unimplemented") }
func (c *GroupedRateController[I]) Close(mode ShutdownMode)            { panic("unimplemented") }
func (c *GroupedRateController[I]) Done() <-chan struct{}              { panic("unimplemented") }
func (c *GroupedRateController[I]) Snapshot() GroupedSnapshot          { panic("unimplemented") }
func (c *GroupedRateController[I]) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// GroupConfig configures one dynamic child (dynamic-group-controller.md).
type GroupConfig struct{}

// ConcurrencyGroup and ThroughputGroup require the child's queue bound: it has
// no default because the key cap multiplies it (D-246, D-265).
// A WithMaxQueued among the options contradicts it and fails validation.
func ConcurrencyGroup(limit int, maxQueued QueueBound, options ...RateOption) GroupConfig {
	panic("unimplemented")
}

func ThroughputGroup(limit int, per time.Duration, strategy ThroughputStrategy, maxQueued QueueBound, options ...ThroughputOption) GroupConfig {
	panic("unimplemented")
}

// DynamicGroupController creates children per comparable key.
type DynamicGroupController[I any, K comparable] struct{}

// NewDynamicGroupController gives every key the same policy (GO-020).
func NewDynamicGroupController[I any, K comparable](groupBy func(I) K, group GroupConfig, idleTimeToLive time.Duration, maxActiveGroups int, options ...DynamicOption) (*DynamicGroupController[I, K], error) {
	panic("unimplemented")
}

// NewDynamicGroupControllerFunc computes each key's policy (GO-020).
func NewDynamicGroupControllerFunc[I any, K comparable](groupBy func(I) K, configureGroup func(K) GroupConfig, idleTimeToLive time.Duration, maxActiveGroups int, options ...DynamicOption) (*DynamicGroupController[I, K], error) {
	panic("unimplemented")
}

func (c *DynamicGroupController[I, K]) For(input I) *GroupGate             { panic("unimplemented") }
func (c *DynamicGroupController[I, K]) Close(mode ShutdownMode)            { panic("unimplemented") }
func (c *DynamicGroupController[I, K]) Done() <-chan struct{}              { panic("unimplemented") }
func (c *DynamicGroupController[I, K]) Snapshot() DynamicSnapshot          { panic("unimplemented") }
func (c *DynamicGroupController[I, K]) Subscribe(buffer int) *Subscription { panic("unimplemented") }
