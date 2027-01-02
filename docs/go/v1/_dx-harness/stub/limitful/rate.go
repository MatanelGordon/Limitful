package limitful

import (
	"context"
	"time"
)

// RateController (rate-controller.md, controller.md).
type RateController struct{}

func NewRateController(concurrency int, options ...RateOption) (*RateController, error) {
	panic("unimplemented")
}

func (c *RateController) Do(ctx context.Context, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (c *RateController) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (c *RateController) CanStartNow(job JobOptions) bool { panic("unimplemented") }
func (c *RateController) EstimatedStartAt(job JobOptions) (StartEstimate, bool) {
	panic("unimplemented")
}
func (c *RateController) Close(mode ShutdownMode)            { panic("unimplemented") }
func (c *RateController) Done() <-chan struct{}              { panic("unimplemented") }
func (c *RateController) Snapshot() RateSnapshot             { panic("unimplemented") }
func (c *RateController) Warnings() []ConfigWarning          { panic("unimplemented") }
func (c *RateController) Subscribe(buffer int) *Subscription { panic("unimplemented") }

// ThroughputStrategy is a positional constructor argument.
type ThroughputStrategy struct{ kind StrategyKind }

func (s ThroughputStrategy) Kind() StrategyKind { panic("unimplemented") }
func (s ThroughputStrategy) Capacity() int      { panic("unimplemented") }

// StrategyKind tells the strategies apart.
type StrategyKind int

const (
	FixedWindowKind StrategyKind = iota + 1
	SlidingWindowKind
	TokenBucketKind
)

func (k StrategyKind) String() string { panic("unimplemented") }

func FixedWindow() ThroughputStrategy             { panic("unimplemented") }
func SlidingWindow() ThroughputStrategy           { panic("unimplemented") }
func TokenBucket(capacity int) ThroughputStrategy { panic("unimplemented") }

// Quota is an additional throughput gate.
type Quota struct{ _ [0]func() }

func ManualQuota(initial int) Quota                               { panic("unimplemented") }
func RefillQuota(capacity, amount int, every time.Duration) Quota { panic("unimplemented") }
func ResetQuota(capacity int, every time.Duration) Quota          { panic("unimplemented") }

// ThroughputController (throughput-controller.md).
type ThroughputController struct{}

func NewThroughputController(limit int, per time.Duration, strategy ThroughputStrategy, options ...ThroughputOption) (*ThroughputController, error) {
	panic("unimplemented")
}

func (c *ThroughputController) Do(ctx context.Context, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (c *ThroughputController) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	panic("unimplemented")
}
func (c *ThroughputController) CanStartNow(job JobOptions) bool { panic("unimplemented") }
func (c *ThroughputController) EstimatedStartAt(job JobOptions) (StartEstimate, bool) {
	panic("unimplemented")
}
func (c *ThroughputController) AdjustQuota(delta int) error        { panic("unimplemented") }
func (c *ThroughputController) Close(mode ShutdownMode)            { panic("unimplemented") }
func (c *ThroughputController) Done() <-chan struct{}              { panic("unimplemented") }
func (c *ThroughputController) Snapshot() ThroughputSnapshot       { panic("unimplemented") }
func (c *ThroughputController) Warnings() []ConfigWarning          { panic("unimplemented") }
func (c *ThroughputController) Subscribe(buffer int) *Subscription { panic("unimplemented") }

var (
	_ Controller = (*RateController)(nil)
	_ Controller = (*ThroughputController)(nil)
	_ Controller = (*GroupGate)(nil)
)
