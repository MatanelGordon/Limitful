package limitful

import "time"

// sharedRate meters the credits of one shared rate. On top of a [meter] it can
// take more credits than can be available at once, give them back and change its
// rule.
//
// One instance's part of a rate is enforced by charging the claim's cost once
// for every instance. That divides limits and bursts alike without rounding a
// rate.
type sharedRate struct {
	limit    int
	per      time.Duration
	strategy ThroughputStrategy
	meter    meter

	// notBefore holds back what follows a charge too large to be available at
	// once: the rest is paid for with time.
	notBefore time.Time
}

// rateSpend is what a claim took, as needed to give it back.
type rateSpend struct {
	spent
	// notBefore is the rate's value after the spend, and before is the one it
	// replaced. Both are zero if the spend left it alone.
	notBefore, before time.Time
}

func newSharedRate(rule SynchronizationClaim, now time.Time) *sharedRate {
	return &sharedRate{
		limit: rule.Limit, per: rule.Per, strategy: rule.Strategy,
		meter: rule.Strategy.meter(rule.Limit, rule.Per, now),
	}
}

// wait returns how long until charge can be spent, or zero if it can be now.
func (r *sharedRate) wait(charge int, now time.Time) time.Duration {
	fits := r.meter.fits(now, min(charge, r.meter.most()))
	return max(later(fits, r.notBefore).Sub(now), 0)
}

// spend takes charge, whether or not it is available.
func (r *sharedRate) spend(charge int, now time.Time) rateSpend {
	most := r.meter.most()
	s := rateSpend{spent: r.meter.spend(now, min(charge, most))}
	if charge > most {
		if until := now.Add(divideUp(charge, r.per, 0, r.limit)); until.After(r.notBefore) {
			s.notBefore, s.before = until, r.notBefore
			r.notBefore = until
		}
	}
	return s
}

// refund gives back a spend, unless its credits have come back by themselves.
func (r *sharedRate) refund(s rateSpend, now time.Time) {
	if !s.notBefore.IsZero() && r.notBefore.Equal(s.notBefore) {
		r.notBefore = s.before
	}
	r.meter.refund(now, s.spent)
}

// follow changes the rule. Credits already spent keep counting. A newer
// configuration makes none available at the moment it arrives.
func (r *sharedRate) follow(rule SynchronizationClaim, newer bool, now time.Time) {
	if rule.Limit == r.limit && rule.Per == r.per && rule.Strategy == r.strategy {
		return
	}
	left := r.meter.left(now)
	if rule.Per == r.per && rule.Strategy == r.strategy {
		r.meter.resize(now, rule.Limit)
	} else {
		// What is left is all that the new meter knows about the old one.
		r.meter, newer = rule.Strategy.meter(rule.Limit, rule.Per, now), true
	}
	r.limit, r.per, r.strategy = rule.Limit, rule.Per, rule.Strategy
	if gained := r.meter.left(now) - left; newer && gained > 0 {
		r.meter.spend(now, gained)
	}
}

// idle reports whether a new rate would allow no more than this one.
func (r *sharedRate) idle(now time.Time) bool {
	return !r.notBefore.After(now) && r.meter.left(now) >= r.meter.most()
}
