package limitful

import "time"

// StrategyKind tells the throughput strategies apart.
type StrategyKind int

const (
	// FixedWindowKind is the kind of [FixedWindow].
	FixedWindowKind StrategyKind = iota + 1
	// SlidingWindowKind is the kind of [SlidingWindow].
	SlidingWindowKind
	// TokenBucketKind is the kind of [TokenBucket].
	TokenBucketKind
)

// String returns the kind's stable lower-case name.
func (k StrategyKind) String() string {
	switch k {
	case FixedWindowKind:
		return "fixed-window"
	case SlidingWindowKind:
		return "sliding-window"
	case TokenBucketKind:
		return "token-bucket"
	}
	return "unknown"
}

// ThroughputStrategy says how a rate is enforced. Choose one with
// [FixedWindow], [SlidingWindow] or [TokenBucket]; the zero value is refused.
type ThroughputStrategy struct {
	kind     StrategyKind
	capacity int // token bucket only
}

// FixedWindow allows the limit in each consecutive period, counted from the
// controller's creation. Two full windows may touch, so up to twice the limit
// can start around a boundary.
func FixedWindow() ThroughputStrategy { return ThroughputStrategy{kind: FixedWindowKind} }

// SlidingWindow allows the limit in every interval of one period's length. It
// remembers 1024 distinct start times exactly; in a busier period a later job
// may wait up to 1/1024 of the period longer than the rule asks, never shorter.
func SlidingWindow() ThroughputStrategy { return ThroughputStrategy{kind: SlidingWindowKind} }

// TokenBucket refills credits evenly at the configured rate and lets at most
// capacity of them accumulate for a burst. The bucket starts full.
func TokenBucket(capacity int) ThroughputStrategy {
	return ThroughputStrategy{kind: TokenBucketKind, capacity: capacity}
}

// Kind returns which strategy it is, or zero for the zero value. A
// [SynchronizationScope] reads it from a claim.
func (s ThroughputStrategy) Kind() StrategyKind { return s.kind }

// Capacity returns the capacity of a [TokenBucket], or zero for the other
// strategies.
func (s ThroughputStrategy) Capacity() int { return s.capacity }

type quotaKind int

const (
	quotaManual quotaKind = iota + 1
	quotaRefill
	quotaReset
)

// Quota is a credit balance checked in addition to the rate. Choose one with
// [ManualQuota], [RefillQuota] or [ResetQuota]; the zero value is refused.
type Quota struct {
	kind     quotaKind
	capacity int
	amount   int
	every    time.Duration
}

// ManualQuota starts with initial credits and changes only through
// [ThroughputController.AdjustQuota]. Nobody knows when that comes, so a job
// that waits for it has no estimated start, and its [EligibilityDelayed] event
// has a zero Duration.
func ManualQuota(initial int) Quota { return Quota{kind: quotaManual, capacity: initial} }

// RefillQuota starts full and adds amount credits per interval, up to
// capacity.
func RefillQuota(capacity, amount int, every time.Duration) Quota {
	return Quota{kind: quotaRefill, capacity: capacity, amount: amount, every: every}
}

// ResetQuota starts full and returns to exactly capacity at each interval.
func ResetQuota(capacity int, every time.Duration) Quota {
	return Quota{kind: quotaReset, capacity: capacity, every: every}
}
