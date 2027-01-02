package limitful_test

import (
	"strconv"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// sharedStart is a granted rate claim. charged is its cost once for every
// instance that shares the limit.
type sharedStart struct {
	at      time.Duration
	charged int
}

// checkShare compares the latest grant with all the earlier ones. The first
// grant is where the fixed windows begin.
func checkShare(t *testing.T, claim limitful.SynchronizationClaim, starts []sharedStart) {
	t.Helper()
	most, kind := claim.Limit, claim.Strategy.Kind()
	if kind == limitful.TokenBucketKind {
		most = claim.Strategy.Capacity()
	}
	latest := starts[len(starts)-1]
	// inRule counts what a window or the bucket recorded, and owed what has to
	// have been paid for with time before the latest grant.
	inRule, owed := 0, 0
	for i := len(starts) - 1; i >= 0; i-- {
		past := latest.at - starts[i].at
		inRule += min(starts[i].charged, most)
		switch {
		case kind == limitful.SlidingWindowKind && past < claim.Per && inRule > claim.Limit,
			kind == limitful.FixedWindowKind && (starts[i].at-starts[0].at)/claim.Per == (latest.at-starts[0].at)/claim.Per && inRule > claim.Limit:
			t.Fatalf("%+v: %d credits in one window: %v", claim, inRule, starts[i:])
		case kind == limitful.TokenBucketKind && inRule*int(claim.Per) > most*int(claim.Per)+claim.Limit*int(past):
			t.Fatalf("%+v: %d credits in %d: %v", claim, inRule, past, starts[i:])
		}
		if i == len(starts)-1 {
			continue
		}
		owed += starts[i].charged
		burst := most
		if kind == limitful.FixedWindowKind {
			burst = 2 * claim.Limit // two full windows may touch
		}
		if owed*int(claim.Per) > burst*int(claim.Per)+claim.Limit*int(past) {
			t.Fatalf("%+v: %d credits were not paid for in %d: %v", claim, owed, past, starts[i:])
		}
	}
}

// SP-019: one instance's part of a rate keeps the limit in every window and in
// the long run, also when a job costs more than the part holds, and the time a
// denial names is enough.
func FuzzPartOfARateStaysWithinItsLimit(f *testing.F) {
	seed(f, 500, 100)
	f.Fuzz(func(t *testing.T, data []byte) {
		s := tape(data)
		clock := limitfultest.NewManualClock(time.Unix(0, 0))
		provider, err := limitful.NewInMemorySynchronization(limitful.WithClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		defer provider.Close()
		scope := provider.Scope("search").(*limitful.InMemoryScope)
		claim := limitful.SynchronizationClaim{Limit: 1 + s.next(9), Per: time.Duration(1 + s.next(23))}
		most := claim.Limit
		switch s.next(3) {
		case 0:
			claim.Strategy = limitful.FixedWindow()
		case 1:
			claim.Strategy = limitful.SlidingWindow()
		default:
			most = 1 + s.next(9)
			claim.Strategy = limitful.TokenBucket(most)
		}
		divisor := 1 + s.next(5)
		var starts []sharedStart
		for number := 0; len(s) > 0 && number < 64; number++ {
			clock.Advance(time.Duration(s.next(12)))
			claim.ID, claim.Cost = strconv.Itoa(number), 1+s.next(most)
			decision, err := scope.ClaimPart(t.Context(), claim, divisor)
			if err != nil {
				t.Fatal(err)
			}
			if decision.Granted == nil {
				if decision.RetryAfter <= 0 {
					t.Fatalf("%+v: denied without a time to retry", claim)
				}
				clock.Advance(decision.RetryAfter)
				if decision, err = scope.ClaimPart(t.Context(), claim, divisor); err != nil || decision.Granted == nil {
					t.Fatalf("%+v: denied again after the time it named: %+v, %v", claim, decision, err)
				}
			}
			starts = append(starts, sharedStart{clock.Now().Sub(time.Unix(0, 0)), claim.Cost * divisor})
			checkShare(t, claim, starts)
		}
	})
}
