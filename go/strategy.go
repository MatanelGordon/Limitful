package limitful

import "time"

type strategyKind int

const (
	strategyFixed strategyKind = iota + 1
	strategySliding
	strategyBucket
)

// ThroughputStrategy says how a rate is enforced. Choose one with
// [FixedWindow], [SlidingWindow] or [TokenBucket]; the zero value is refused.
type ThroughputStrategy struct {
	kind     strategyKind
	capacity int // token bucket only
}

// FixedWindow allows the limit in each consecutive period. Two full windows
// may touch, so up to twice the limit can start around a boundary.
func FixedWindow() ThroughputStrategy { return ThroughputStrategy{kind: strategyFixed} }

// SlidingWindow allows the limit in every interval of one period's length.
func SlidingWindow() ThroughputStrategy { return ThroughputStrategy{kind: strategySliding} }

// TokenBucket refills credits evenly at the configured rate and lets at most
// capacity of them accumulate for a burst. The bucket starts full.
func TokenBucket(capacity int) ThroughputStrategy {
	return ThroughputStrategy{kind: strategyBucket, capacity: capacity}
}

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
// AdjustQuota.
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
