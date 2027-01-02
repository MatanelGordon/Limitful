package limitful

import (
	"fmt"
	"math"
	"time"
)

// Attempt describes one failed attempt.
type Attempt struct {
	// Number counts from one.
	Number int
	// Err is the attempt's error.
	Err error
}

// Backoff returns the wait between a failed attempt and the next one.
type Backoff func(Attempt) time.Duration

// RetryPriority is the chance that a retry is admitted ahead of new work.
// Use [RetryPriorityFull], [RetryPriorityNone] or [RetryPriorityProbabilistic].
type RetryPriority struct{ chance float64 }

var (
	// RetryPriorityFull admits every retry ahead of new work.
	RetryPriorityFull = RetryPriority{chance: 1}
	// RetryPriorityNone treats a retry like new work. It is the default.
	RetryPriorityNone = RetryPriority{}
)

// RetryPriorityProbabilistic admits a retry ahead of new work with the given
// chance, from 0 to 1.
func RetryPriorityProbabilistic(chance float64) RetryPriority { return RetryPriority{chance: chance} }

func (p RetryPriority) problem() string {
	if p.chance >= 0 && p.chance <= 1 {
		return ""
	}
	return fmt.Sprintf("chance must be between 0 and 1, got %v", p.chance)
}

// ExponentialBackoff waits base before the first retry and twice the previous
// wait before each later one, up to maximum. A maximum of zero or less sets no
// limit. A base of zero or less means no wait at all. It adds no jitter, so
// clients that fail together also retry together.
func ExponentialBackoff(base, maximum time.Duration) Backoff {
	if maximum <= 0 {
		maximum = math.MaxInt64
	}
	return func(a Attempt) time.Duration {
		wait := max(base, 0)
		for n := 1; n < a.Number && wait > 0; n++ {
			if wait > maximum/2 {
				return maximum // doubling would pass maximum and might overflow
			}
			wait *= 2
		}
		return min(wait, maximum)
	}
}
