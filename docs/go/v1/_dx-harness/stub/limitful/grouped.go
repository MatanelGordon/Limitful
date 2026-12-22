package limitful

import (
	"context"
	"time"
)

// Group is one static lane (grouped-rate-controller.md). A zero MaxQueued
// means the default bound of 1024 (GO-004).
type Group[I any] struct {
	Name        string
	Concurrency int
	MaxQueued   int
	Match       func(I) bool
	Options     []GroupOption
}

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

// ConcurrencyGroup and ThroughputGroup take the child's queue bound
// positionally: it has no default because the key cap multiplies it (D-246).
// A WithMaxQueued among the options contradicts it and fails validation.
func ConcurrencyGroup(limit, maxQueued int, options ...RateOption) GroupConfig {
	panic("unimplemented")
}

func ThroughputGroup(limit int, per time.Duration, strategy ThroughputStrategy, maxQueued int, options ...ThroughputOption) GroupConfig {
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
