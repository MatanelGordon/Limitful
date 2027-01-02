// Package providertest checks that a [limitful.SynchronizationProvider] keeps
// its contract, the way testing/slogtest does for log handlers.
package providertest

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Subject is a healthy provider on a backend that no other test uses, and the
// controls over the world around it.
type Subject struct {
	// Provider is the instance under test and the only live one. The test
	// closes it.
	Provider limitful.SynchronizationProvider
	// Advance moves the time that Provider and its backend see, and returns when
	// everything that falls due has happened.
	Advance func(d time.Duration)

	// Join returns one more live instance on the same backend, once Provider
	// knows of it. While an Outage lasts, it returns an instance that has not
	// reached the backend yet. The test closes it. Without Join, the cases with
	// several instances are skipped.
	Join func() limitful.SynchronizationProvider
	// Crash makes an instance returned by Join stop without leaving, and
	// returns once the time has passed after which Provider must have removed
	// it. Without Crash, that case is skipped.
	Crash func(peer limitful.SynchronizationProvider)
	// Outage cuts every instance off the backend, or restores it, and returns
	// once they have all noticed and, after a restore, recovered. Without
	// Outage, the case of a lost backend is skipped.
	Outage func(down bool)
}

// Test runs the contract against the providers that open returns, a new one
// for each case.
func Test(t *testing.T, open func(t *testing.T) Subject) {
	t.Helper()
	TestIn(t, func(t *testing.T, run func(*testing.T)) { run(t) }, open)
}

// TestIn is [Test] with each case, open included, run by surround. Pass
// [testing/synctest.Test] for a provider whose background work needs the
// virtual time of a bubble.
func TestIn(t *testing.T, surround func(t *testing.T, run func(*testing.T)), open func(t *testing.T) Subject) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			surround(t, func(t *testing.T) {
				subject := open(t)
				t.Cleanup(subject.Provider.Close)
				c.run(t, &world{Subject: subject, t: t})
			})
		})
	}
}

var cases = []struct {
	name string
	run  func(*testing.T, *world)
}{
	{"describes itself", describesItself},
	{"refuses what it can never grant", refusesTheImpossible},
	{"releases exactly one claim", releasesExactlyOneClaim},
	{"wakes or names a time after a denial", wakesAfterADenial},
	{"ends notifications", endsNotifications},
	{"separates scopes", separatesScopes},
	{"checks group and ceiling together", checksGroupAndCeilingTogether},
	{"meters a rate", metersARate},
	{"returns unused credits", returnsUnusedCredits},
	{"holds a slot for a rate under a ceiling", holdsASlotForARate},
	{"lets no old epoch raise a limit", letsNoOldEpochRaiseALimit},
	{"holds nothing after an ended context", holdsNothingAfterAnEndedContext},
	{"closes", closes},
	{"shares a limit between instances", sharesBetweenInstances},
	{"stays exact under contention", staysExactUnderContention},
	{"gives back the claims of a closed instance", freesAClosedInstance},
	{"gives back the claims of a dead instance", freesADeadInstance},
	{"goes on with a part during an outage", goesOnDuringAnOutage},
	{"takes no larger part during an outage", keepsItsPartDuringAnOutage},
	{"starts during an outage", startsDuringAnOutage},
}

// world is a subject with shorthands for the cases.
type world struct {
	Subject
	t *testing.T
}

// period is that of every rate. A subject on real time has to wait for it a few
// times, and must not take as long between two claims.
const period = 4 * time.Second

// patience is how long the test waits in real time for what a provider does in
// the background.
const patience = 10 * time.Second

var lastID atomic.Uint64

// slot returns a new concurrency claim.
func slot(limit int) limitful.SynchronizationClaim {
	return limitful.SynchronizationClaim{ID: strconv.FormatUint(lastID.Add(1), 10), Limit: limit, Cost: 1}
}

// credits returns a new claim on a rate per period.
func credits(cost, limit int) limitful.SynchronizationClaim {
	claim := slot(limit)
	claim.Cost, claim.Per, claim.Strategy = cost, period, limitful.SlidingWindow()
	return claim
}

// inGroup makes a claim one of a group under a ceiling.
func inGroup(claim limitful.SynchronizationClaim, group string, ceiling int) limitful.SynchronizationClaim {
	claim.Group, claim.GlobalConcurrency = group, ceiling
	return claim
}

func (w *world) orders() limitful.SynchronizationScope { return w.Provider.Scope("orders") }

func (w *world) ask(scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.ClaimDecision {
	w.t.Helper()
	decision, err := scope.Claim(w.t.Context(), claim)
	if err != nil {
		w.t.Fatalf("Claim(%+v): %v", claim, err)
	}
	return decision
}

func (w *world) take(scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.GrantedClaim {
	w.t.Helper()
	decision := w.ask(scope, claim)
	if decision.Granted == nil {
		w.t.Fatalf("denied: %+v", claim)
	}
	if decision.Granted.Claim != claim {
		w.t.Fatalf("granted %+v for %+v", decision.Granted.Claim, claim)
	}
	return *decision.Granted
}

func (w *world) refuse(scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.ClaimDecision {
	w.t.Helper()
	decision := w.ask(scope, claim)
	if decision.Granted != nil {
		w.t.Fatalf("granted beyond the limit: %+v", claim)
	}
	if decision.RetryAfter < 0 {
		w.t.Fatalf("RetryAfter is negative: %v", decision.RetryAfter)
	}
	return decision
}

func (w *world) release(scope limitful.SynchronizationScope, grant limitful.GrantedClaim) {
	w.t.Helper()
	if err := scope.Release(w.t.Context(), grant); err != nil {
		w.t.Fatalf("Release: %v", err)
	}
}

func (w *world) withdraw(scope limitful.SynchronizationScope, grant limitful.GrantedClaim) {
	w.t.Helper()
	if err := scope.Withdraw(w.t.Context(), grant); err != nil {
		w.t.Fatalf("Withdraw: %v", err)
	}
}

func (w *world) join() limitful.SynchronizationProvider {
	w.t.Helper()
	if w.Join == nil {
		w.t.Skip("the subject has no Join")
	}
	peer := w.Join()
	w.t.Cleanup(peer.Close)
	if live := w.Provider.Snapshot().LiveInstances; live != 2 {
		w.t.Fatalf("%d live instances after a join, want 2", live)
	}
	return peer
}

// watch returns a channel that receives after every notification.
func (w *world) watch(scope limitful.SynchronizationScope) <-chan struct{} {
	notified := make(chan struct{}, 1)
	stop := scope.Notify(func() {
		select {
		case notified <- struct{}{}:
		default:
		}
	})
	w.t.Cleanup(func() { stop(); stop() })
	return notified
}

// await waits for a notification.
func (w *world) await(notified <-chan struct{}) {
	w.t.Helper()
	select {
	case <-notified:
	case <-time.After(patience):
		w.t.Fatal("no notification")
	}
}

// expect waits for events of these kinds, and passes over failures, which a
// provider may report at any time.
func (w *world) expect(stream *limitful.Subscription, kinds ...limitful.EventKind) {
	w.t.Helper()
	for _, want := range kinds {
		e, ok := w.event(stream)
		for ok && e.Kind == limitful.Failed {
			e, ok = w.event(stream)
		}
		if !ok || e.Kind != want {
			w.t.Fatalf("got the event %v (stream open: %v), want %v", e.Kind, ok, want)
		}
	}
}

func (w *world) event(stream *limitful.Subscription) (e limitful.Event, ok bool) {
	w.t.Helper()
	select {
	case e, ok = <-stream.Events:
	case <-time.After(patience):
		w.t.Fatal("no event, and the stream has not ended")
	}
	return e, ok
}
