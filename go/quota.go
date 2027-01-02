package limitful

import (
	"fmt"
	"math"
	"time"
)

// balance is the state of a [Quota]. Refills and resets are worked out when it
// is read: nothing runs in the background.
type balance struct {
	quota  Quota
	stored int
	// applied is when the last refill or reset took effect. Intervals follow
	// one another from the creation of the gate.
	applied time.Time
}

func newBalance(quota Quota, now time.Time) *balance {
	return &balance{quota: quota, stored: quota.capacity, applied: now}
}

func (b *balance) clone() *balance { c := *b; return &c }

// most returns the highest balance that is ever possible.
func (b *balance) most() int {
	if b.quota.kind == quotaManual {
		return math.MaxInt
	}
	return b.quota.capacity
}

// update applies every refill or reset that is due.
func (b *balance) update(now time.Time) {
	if b.quota.kind == quotaManual {
		return
	}
	every := b.quota.every
	// Sub stops at 292 years, so a greater leap takes more than one round.
	for past := now.Sub(b.applied); past >= every; past = now.Sub(b.applied) {
		b.applied = b.applied.Add(past - past%every)
		missing := b.quota.capacity - b.stored
		if b.quota.kind == quotaReset || int64(past/every) >= int64(refills(missing, b.quota.amount)) {
			b.stored = b.quota.capacity
		} else {
			b.stored += int(past/every) * b.quota.amount
		}
	}
}

// refills returns how many refills of amount it takes to add missing credits.
func refills(missing, amount int) int {
	n := missing / amount
	if missing%amount != 0 {
		n++
	}
	return n
}

// fits returns when the balance covers cost. Any time that is not after now
// means that it does now. It reports false when only AdjustQuota can help.
func (b *balance) fits(now time.Time, cost int) (time.Time, bool) {
	b.update(now)
	if cost <= b.stored {
		return time.Time{}, true
	}
	switch b.quota.kind {
	case quotaRefill:
		wait, _ := divideUp(refills(cost-b.stored, b.quota.amount), b.quota.every, 0, 1)
		return b.applied.Add(wait), true
	case quotaReset:
		return b.applied.Add(b.quota.every), true
	}
	return time.Time{}, false
}

// restored returns when the balance is what it was at creation, or false if
// time alone does not bring it there.
func (b *balance) restored(now time.Time) (time.Time, bool) {
	if b.quota.kind == quotaManual {
		return time.Time{}, b.stored == b.quota.capacity
	}
	return b.fits(now, b.quota.capacity)
}

func (b *balance) spend(now time.Time, cost int) {
	b.update(now)
	b.stored -= cost
}

// adjust adds delta credits, up to the highest possible balance, or takes
// -delta away. It changes nothing when there are fewer than that.
func (b *balance) adjust(now time.Time, delta int) (previous, current int, err error) {
	b.update(now)
	previous = b.stored
	if delta < 0 && previous+delta < 0 {
		return previous, previous, fmt.Errorf("a change of %d exceeds the balance of %d", delta, previous)
	}
	b.stored += min(delta, b.most()-previous)
	return previous, b.stored, nil
}
