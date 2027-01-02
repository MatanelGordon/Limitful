package limitful

import (
	"math"
	"time"
)

// maxSpends is how many distinct starts a sliding window remembers exactly.
// Later ones are merged over at most one maxSpends-th of the period, which can
// only make a job wait longer.
const maxSpends = 4096

// sharedRate meters the credits of one shared rate.
//
// One instance's part of a rate is enforced by charging the claim's cost once
// for every instance. That divides limits and bursts alike without rounding a
// rate.
type sharedRate struct {
	limit    int
	per      time.Duration
	strategy ThroughputStrategy

	// Windows: the credits spent in the current one. A fixed window began at
	// start. A sliding one is the sum of spends, oldest first.
	used   int
	start  time.Time
	spends []spendGroup

	// Token bucket: the tokens there were at the time of filled.
	tokens float64
	filled time.Time

	// notBefore holds back what follows a charge too large to be available at
	// once: the rest is paid for with time.
	notBefore time.Time
}

// spendGroup is the credits spent from first to last.
type spendGroup struct {
	first, last time.Time
	credits     int
}

// rateSpend is what a claim took, as needed to give it back.
type rateSpend struct {
	at      time.Time
	credits int
	// notBefore is the meter's value after the spend, and before is the one it
	// replaced. Both are zero if the spend left it alone.
	notBefore, before time.Time
}

func newSharedRate(rule SynchronizationClaim, now time.Time) *sharedRate {
	return &sharedRate{
		limit: rule.Limit, per: rule.Per, strategy: rule.Strategy,
		start: now, filled: now, tokens: float64(rule.Strategy.Capacity()),
	}
}

// most returns the credits that can be available at once.
func (r *sharedRate) most() int {
	if r.isBucket() {
		return r.strategy.Capacity()
	}
	return r.limit
}

func (r *sharedRate) isBucket() bool { return r.strategy.Kind() == TokenBucketKind }

// wait returns how long until charge can be spent, or zero if it can be now.
func (r *sharedRate) wait(charge int, now time.Time) time.Duration {
	r.advance(now)
	credits := min(charge, r.most())
	wait := r.notBefore.Sub(now)
	switch {
	case r.isBucket():
		// The margin absorbs floating-point rounding, far below one credit.
		if missing := float64(credits) - r.tokens; missing > 1e-6 {
			wait = max(wait, r.timeToEarn(missing))
		}
	case credits <= r.limit-r.used:
	case r.strategy.Kind() == FixedWindowKind:
		wait = max(wait, r.start.Add(r.per).Sub(now))
	default:
		excess := r.used - r.limit + credits
		for _, s := range r.spends {
			if excess -= s.credits; excess <= 0 {
				wait = max(wait, s.last.Add(r.per).Sub(now))
				break
			}
		}
	}
	return max(wait, 0)
}

// spend takes charge, whether or not it is available.
func (r *sharedRate) spend(charge int, now time.Time) rateSpend {
	r.advance(now)
	spent := rateSpend{at: now, credits: min(charge, r.most())}
	if spent.credits < charge {
		if until := r.paidUntil(charge, now); until.After(r.notBefore) {
			spent.notBefore, spent.before = until, r.notBefore
			r.notBefore = until
		}
	}
	r.take(spent.credits, now)
	return spent
}

// paidUntil returns until when a charge that cannot be available at once holds
// back what follows. Under a fixed window that is the end of the whole windows
// it takes: were the rest of the last one free, it could be spent just before
// the next one begins, again and again.
func (r *sharedRate) paidUntil(charge int, now time.Time) time.Time {
	if r.strategy.Kind() != FixedWindowKind {
		return now.Add(r.timeToEarn(float64(charge)))
	}
	windows := min(int64((charge-1)/r.limit)+1, int64(math.MaxInt64/r.per))
	return r.start.Add(time.Duration(windows) * r.per)
}

func (r *sharedRate) take(credits int, now time.Time) {
	r.used += credits
	switch {
	case r.isBucket():
		r.tokens = max(0, r.tokens-float64(credits))
	case r.strategy.Kind() == SlidingWindowKind:
		if n := len(r.spends); n > 0 {
			latest := &r.spends[n-1]
			if latest.last.Equal(now) || n >= maxSpends && now.Sub(latest.first) < r.per/maxSpends {
				latest.last = now
				latest.credits += credits
				return
			}
		}
		r.spends = append(r.spends, spendGroup{first: now, last: now, credits: credits})
	}
}

// refund gives back a spend, unless its credits have come back by themselves.
func (r *sharedRate) refund(spent rateSpend, now time.Time) {
	r.advance(now)
	if !spent.notBefore.IsZero() && r.notBefore.Equal(spent.notBefore) {
		r.notBefore = spent.before
	}
	switch {
	case r.isBucket():
		r.tokens = min(float64(r.strategy.Capacity()), r.tokens+float64(spent.credits))
	case r.strategy.Kind() == FixedWindowKind:
		if !spent.at.Before(r.start) {
			r.used = max(0, r.used-spent.credits)
		}
	default:
		for i := len(r.spends) - 1; i >= 0; i-- {
			if s := &r.spends[i]; !s.first.After(spent.at) {
				if !s.last.Before(spent.at) {
					credits := min(spent.credits, s.credits)
					s.credits -= credits
					r.used -= credits
				}
				return
			}
		}
	}
}

// advance brings the state to now.
func (r *sharedRate) advance(now time.Time) {
	switch {
	case r.isBucket():
		if elapsed := now.Sub(r.filled); elapsed > 0 {
			earned := float64(elapsed) / float64(r.per) * float64(r.limit)
			r.tokens = min(float64(r.strategy.Capacity()), r.tokens+earned)
			r.filled = now
		}
	case r.strategy.Kind() == FixedWindowKind:
		if elapsed := now.Sub(r.start); elapsed >= r.per {
			r.start = r.start.Add(elapsed / r.per * r.per)
			r.used = 0
		}
	default:
		expired := 0
		for expired < len(r.spends) && now.Sub(r.spends[expired].last) >= r.per {
			r.used -= r.spends[expired].credits
			expired++
		}
		r.spends = r.spends[expired:]
	}
}

// follow changes the rule. Credits already spent keep counting. A newer
// configuration makes none available at the moment it arrives.
func (r *sharedRate) follow(rule SynchronizationClaim, newer bool, now time.Time) {
	if rule.Limit == r.limit && rule.Per == r.per && rule.Strategy == r.strategy {
		return
	}
	r.advance(now)
	if r.isBucket() || rule.Per != r.per || rule.Strategy != r.strategy {
		available := r.available()
		notBefore := r.notBefore
		*r = *newSharedRate(rule, now)
		r.notBefore = notBefore
		if spent := r.most() - int(available); spent > 0 {
			r.take(spent, now)
		}
		return
	}
	raise := rule.Limit - r.limit
	r.limit = rule.Limit
	if newer && raise > 0 {
		r.take(raise, now)
	}
}

func (r *sharedRate) available() float64 {
	if r.isBucket() {
		return r.tokens
	}
	return float64(max(0, r.limit-r.used))
}

// idle reports whether a new meter would allow no more than this one.
func (r *sharedRate) idle(now time.Time) bool {
	r.advance(now)
	return !r.notBefore.After(now) && r.available() >= float64(r.most())
}

func (r *sharedRate) timeToEarn(credits float64) time.Duration {
	nanos := math.Ceil(credits / float64(r.limit) * float64(r.per))
	if nanos >= math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(nanos)
}
