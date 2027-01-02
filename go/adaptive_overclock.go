package limitful

import "fmt"

// Shares of the limit in use at which an overclock starts and ends. The first
// counts against the limit in force and the second against the nominal one, so
// no amount of use is on both sides.
const (
	enterUtilization = 0.9
	exitUtilization  = 0.8
)

// DefaultOverclockPolicy returns a policy for [WithAdaptive] that keeps the
// limit at nominal and raises it to the controller's own number, the ceiling,
// while demand is sustained. It never goes below nominal.
//
// It asks for the ceiling when jobs wait although at least 90% of the limit is
// in use, and for nominal again when less than 80% of nominal is needed. One
// outcome that [WithClassify] calls [Throttled] or [Overloaded] ends an
// overclock, and so does an unsafe or stale [WithSafety] reading.
//
// The controller grants a raise only after ten evaluations in a row, one per
// second, have asked for it and a job has succeeded meanwhile. It ends an
// overclock after one minute, and allows the next one a minute later.
//
// The minute bounds the time that the limit is raised. Under [TokenBucket] it
// bounds the extra work too. A [FixedWindow] or [SlidingWindow] counts its whole
// current period against the limit in force, so a raise lets the full ceiling
// start in that period, whenever it comes. With a period of a minute or more,
// nearly every one can reach the ceiling while demand lasts.
//
// A controller refuses a nominal value that is not positive. One at or above
// its ceiling leaves no room to overclock: that is a warning, and the
// controller runs at its ceiling.
//
// Give the policy to WithAdaptive directly. A controller does not see the
// nominal value of a policy that wraps this one, and takes its own number. It
// then starts there instead of at nominal and has no time limit or cooldown
// for an overclock, so this policy never asks for one: at every evaluation it
// asks for nominal, for the reason "wrapped".
//
// The numbers in this comment hold for now and may change.
func DefaultOverclockPolicy(nominal int) AdaptiveCapacityPolicy {
	return overclockPolicy{nominal: nominal}
}

type overclockPolicy struct{ nominal int }

func (p overclockPolicy) Propose(o Observation) CapacityProposal {
	nominal := min(max(p.nominal, o.Minimum), o.Maximum)
	used := o.Utilization * float64(o.Effective)
	switch {
	case !o.Fresh:
		return CapacityProposal{Target: nominal, Reason: reasonStale}
	case !o.Safe:
		return CapacityProposal{Target: nominal, Reason: reasonUnsafe}
	case o.Throttled > 0:
		return CapacityProposal{Target: nominal, Reason: "throttled"}
	case o.Overloaded > 0:
		return CapacityProposal{Target: nominal, Reason: "overloaded"}
	case o.Nominal != nominal: // the controller would not bound an overclock
		return CapacityProposal{Target: nominal, Reason: "wrapped"}
	case o.Effective > nominal && used < exitUtilization*float64(nominal):
		return CapacityProposal{Target: nominal, Reason: "demand-fell"}
	case o.Effective > nominal, o.Queued > 0 && o.Utilization >= enterUtilization:
		return CapacityProposal{Target: o.Maximum, Reason: "sustained-demand"}
	}
	return CapacityProposal{Target: nominal, Reason: "steady"}
}

func (p overclockPolicy) Check(ceiling int) []ConfigWarning {
	var message string
	switch {
	case p.nominal <= 0:
		message = fmt.Sprintf("nominal must be positive, got %d", p.nominal)
	case p.nominal >= ceiling:
		message = fmt.Sprintf("nominal %d is not below the limit %d, so there is no room to overclock: the limit stays %d",
			p.nominal, ceiling, ceiling)
	default:
		return nil
	}
	return []ConfigWarning{{Setting: "DefaultOverclockPolicy", Message: message}}
}
