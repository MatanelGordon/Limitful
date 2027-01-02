package limitful

import "time"

// OutcomeClass is the capacity meaning a caller gives to one job outcome.
type OutcomeClass int

const (
	// Success means the operation worked.
	Success OutcomeClass = iota
	// Throttled means the dependency explicitly refused for rate reasons.
	Throttled
	// Overloaded means the dependency is saturated.
	Overloaded
	// TransientFailure is a fault without a capacity meaning.
	TransientFailure
	// CallerError means the request itself was wrong.
	CallerError
	// Ignore excludes the outcome from adaptation.
	Ignore
)

var outcomeClassNames = [...]string{
	Success:          "success",
	Throttled:        "throttled",
	Overloaded:       "overloaded",
	TransientFailure: "transient-failure",
	CallerError:      "caller-error",
	Ignore:           "ignore",
}

// String returns the class's stable lower-case name.
func (c OutcomeClass) String() string {
	if c >= 0 && int(c) < len(outcomeClassNames) {
		return outcomeClassNames[c]
	}
	return "unknown"
}

// Observation is what a controller shows its [AdaptiveCapacityPolicy] at each
// evaluation.
type Observation struct {
	// Nominal is the normal limit: the value given to [DefaultOverclockPolicy],
	// or the controller's own number with any other policy. Effective is the
	// limit in force, and Minimum and Maximum are the bounds every proposal is
	// clamped to.
	Nominal, Effective, Minimum, Maximum int
	// Queued is the current backlog. Throttled and Overloaded count outcomes
	// of those classes during Interval. Jobs that started before the last
	// reduction are left out, so that one burst lowers the limit once.
	Queued, Throttled, Overloaded int
	// Utilization is the used share of Effective now, from 0 to 1. Throughput
	// is the number of jobs completed per second, without cancelled ones and
	// outcomes classified as [CallerError] or [Ignore].
	Utilization, Throughput float64
	// Interval is the time the counts cover.
	Interval time.Duration
	// Safe and Fresh are the result of the [WithSafety] function. Both are
	// true without one.
	Safe, Fresh bool
}

// CapacityProposal is the limit a policy asks for.
type CapacityProposal struct {
	// Target is the requested limit, clamped by the controller.
	Target int
	// Reason is a short code from a small fixed set, safe as a metric label.
	Reason string
}

// ConfigWarning describes a setup that runs but probably does not do what its
// author wanted.
type ConfigWarning struct {
	// Setting names the option the warning is about.
	Setting string
	// Message says what is wrong and what happens instead.
	Message string
}

// String returns the setting and the message.
func (w ConfigWarning) String() string { return w.Setting + ": " + w.Message }

// AdaptiveCapacityPolicy proposes a controller's effective limit from what the
// controller observed. The controller's own number stays the hard ceiling: it
// clamps every proposal. Both methods must be pure and fast, and may be called
// concurrently. While Propose blocks, the limit stays as it is, except that an
// overclock still ends in time, and closing the controller waits.
//
// For now, the controller asks once per second while it has work or the limit
// has yet to settle. It follows a lower target at once, and a higher one only
// after ten evaluations in a row have asked for more. A policy that panics
// counts as one that asks for Nominal. While the [WithSafety] reading is unsafe
// or stale, or an outcome could not be classified, no target above Nominal is
// followed.
//
// A lowered limit is no bound for one job with a large Cost. Under a
// [FixedWindow] or [SlidingWindow] a job that costs more than the limit in
// force starts once its window is empty, and runs alone in it, so it never
// holds up the queue for good. It never costs more than the controller's own
// number.
//
// A shutdown ends an overclock, and the policy is not asked any more: a drain
// runs at the limit in force when it began, which may be a lowered one.
//
// Each move of the limit is a [CapacityChanged] event and each refused target a
// [CapacityRejected] one. Two that happen at the same moment may be delivered
// in either order, so read the limit in force from the controller's Snapshot
// method and not from the last event.
type AdaptiveCapacityPolicy interface {
	// Propose returns the limit the policy wants now.
	Propose(Observation) CapacityProposal
	// Check reports settings that make no sense for a controller whose limit
	// is ceiling. The constructor calls it once; read the result from the
	// controller's Warnings method.
	Check(ceiling int) []ConfigWarning
}

// AdaptiveCapacityFunc adapts a function to an [AdaptiveCapacityPolicy] that
// has nothing to warn about.
type AdaptiveCapacityFunc func(Observation) CapacityProposal

// Propose calls f.
func (f AdaptiveCapacityFunc) Propose(o Observation) CapacityProposal { return f(o) }

// Check returns nil.
func (f AdaptiveCapacityFunc) Check(int) []ConfigWarning { return nil }
