package providertest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// SP-004
func describesItself(t *testing.T, w *world) {
	scope := w.orders()
	if got := scope.Name(); got != "orders" {
		t.Errorf("the scope's name is %q, want orders", got)
	}
	for _, has := range []limitful.Capabilities{w.Provider.Capabilities(), scope.Capabilities()} {
		if has.Mode == "" || !has.Membership || !has.HealthAndDegradation {
			t.Errorf("every provider has a mode, membership and health, got %+v", has)
		}
	}
	want := limitful.ProviderSnapshot{LiveInstances: 1, LimitDivisor: 1}
	if got := w.Provider.Snapshot(); got != want {
		t.Errorf("provider snapshot %+v, want %+v", got, want)
	}
	if got := scope.Snapshot(); got != want {
		t.Errorf("scope snapshot %+v, want %+v", got, want)
	}
}

func refusesTheImpossible(t *testing.T, w *world) {
	type claim = limitful.SynchronizationClaim
	bucket := credits(5, 9)
	bucket.Strategy = limitful.TokenBucket(4)
	for name, tt := range map[string]struct {
		claim  claim
		change func(*claim)
	}{
		"no ID":                   {slot(1), func(c *claim) { c.ID = "" }},
		"no limit":                {slot(1), func(c *claim) { c.Limit = 0 }},
		"negative ceiling":        {slot(1), func(c *claim) { c.GlobalConcurrency = -1 }},
		"no cost":                 {slot(1), func(c *claim) { c.Cost = 0 }},
		"two slots":               {slot(2), func(c *claim) { c.Cost = 2 }},
		"strategy without period": {slot(1), func(c *claim) { c.Strategy = limitful.FixedWindow() }},
		"negative period":         {credits(1, 1), func(c *claim) { c.Per = -1 }},
		"period without strategy": {credits(1, 1), func(c *claim) { c.Strategy = limitful.ThroughputStrategy{} }},
		"cost above the limit":    {credits(1, 2), func(c *claim) { c.Cost = 3 }},
		"cost above the bucket":   {bucket, func(*claim) {}},
	} {
		tt.change(&tt.claim)
		w.impossible(name, w.orders(), tt.claim)
	}
	w.impossible("no scope name", w.Provider.Scope(""), slot(1))
	if t.Failed() {
		return
	}
	w.take(w.orders(), slot(1)) // the refusals took nothing
}

func (w *world) impossible(name string, scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) {
	w.t.Helper()
	decision, err := scope.Claim(w.t.Context(), claim)
	if !errors.Is(err, limitful.ErrInvalidConfig) || decision.Granted != nil {
		w.t.Errorf("%s: got %+v, %v", name, decision, err)
	}
}

// SP-007
func releasesExactlyOneClaim(_ *testing.T, w *world) {
	scope := w.orders()
	held := w.take(scope, slot(1))
	w.release(scope, limitful.GrantedClaim{Claim: slot(1)}) // was never granted
	w.refuse(scope, slot(1))
	w.release(scope, held)
	w.take(scope, slot(1))
	w.release(scope, held)
	w.withdraw(scope, held)
	w.refuse(scope, slot(1))
}

func wakesAfterADenial(t *testing.T, w *world) {
	scope := w.orders()
	held := w.take(scope, slot(1))
	denial := w.refuse(scope, slot(1))
	if denial.RetryAfter > 0 {
		w.release(scope, held)
		w.Advance(denial.RetryAfter)
		w.take(scope, slot(1))
		return
	}
	// The one who is told asks at once, from within the notification. If this
	// hangs, the provider calls it under a lock.
	granted := make(chan struct{}, 1)
	var calls atomic.Int64
	stop := scope.Notify(func() {
		if calls.Add(1) > 100 {
			return // it may be the claim below that notifies
		}
		scope.Snapshot()
		decision, err := scope.Claim(t.Context(), slot(1))
		if err != nil {
			t.Errorf("Claim in a notification: %v", err)
		} else if decision.Granted != nil {
			granted <- struct{}{}
		}
	})
	defer stop()
	w.release(scope, held)
	w.await(granted)
}

func endsNotifications(t *testing.T, w *world) {
	scope := w.orders()
	var stopped atomic.Bool
	stop := scope.Notify(func() {
		if stopped.Load() {
			t.Error("called after stop")
		}
	})
	others := w.watch(scope)
	stop()
	stopped.Store(true)
	stop()
	held := w.take(scope, slot(1))
	w.refuse(scope, slot(1))
	w.release(scope, held)
	w.Advance(period)
	w.Provider.Close()
	w.await(others)
}

// SP-009
func separatesScopes(_ *testing.T, w *world) {
	w.take(w.orders(), slot(1))
	w.refuse(w.orders(), slot(1))
	w.take(w.Provider.Scope("refunds"), slot(1))

	w.take(w.Provider.Scope("search"), credits(1, 1))
	w.refuse(w.Provider.Scope("search"), credits(1, 1))
	w.take(w.Provider.Scope("lookup"), credits(1, 1))
}

// RDS-026
func checksGroupAndCeilingTogether(_ *testing.T, w *world) {
	scope := w.orders()
	first := w.take(scope, inGroup(slot(1), "a", 2))
	w.refuse(scope, inGroup(slot(1), "a", 2)) // the group is full
	w.take(scope, inGroup(slot(2), "b", 2))
	w.refuse(scope, inGroup(slot(2), "b", 2)) // the ceiling is reached
	w.release(scope, first)
	w.take(scope, inGroup(slot(2), "b", 2)) // the denials took nothing
}

func metersARate(t *testing.T, w *world) {
	for _, strategy := range []limitful.ThroughputStrategy{
		limitful.FixedWindow(), limitful.SlidingWindow(), limitful.TokenBucket(4),
	} {
		scope := w.Provider.Scope(strategy.Kind().String())
		claim := func(cost int) limitful.SynchronizationClaim {
			c := credits(cost, 4)
			c.Strategy = strategy
			return c
		}
		w.release(scope, w.take(scope, claim(4))) // a start stays spent
		denial := w.refuse(scope, claim(4))
		if denial.RetryAfter <= 0 || denial.RetryAfter > period {
			t.Errorf("%v: RetryAfter %v, want up to %v", strategy.Kind(), denial.RetryAfter, period)
		}
		w.Advance(denial.RetryAfter)
		w.take(scope, claim(4))
		w.refuse(scope, claim(1))
	}
}

func returnsUnusedCredits(_ *testing.T, w *world) {
	scope := w.orders()
	grant := w.take(scope, credits(2, 2))
	w.withdraw(scope, grant)
	w.withdraw(scope, grant)
	w.take(scope, credits(2, 2))
	w.refuse(scope, credits(1, 2))
}

func holdsASlotForARate(_ *testing.T, w *world) {
	scope := w.orders()
	started := w.take(scope, inGroup(credits(1, 2), "a", 1))
	w.refuse(scope, inGroup(slot(5), "b", 1)) // the slot is taken
	w.release(scope, started)
	unused := w.take(scope, inGroup(credits(1, 2), "a", 1))
	w.withdraw(scope, unused)
	w.take(scope, inGroup(credits(1, 2), "a", 1)) // slot and credit came back
	w.refuse(scope, inGroup(credits(1, 2), "a", 5))
}

// SP-015
func letsNoOldEpochRaiseALimit(_ *testing.T, w *world) {
	at := func(epoch uint64, claim limitful.SynchronizationClaim) limitful.SynchronizationClaim {
		claim.Epoch = epoch
		return claim
	}
	scope := w.orders()
	w.take(scope, at(2, slot(1)))
	w.refuse(scope, at(1, slot(9)))

	search := w.Provider.Scope("search")
	w.take(search, at(2, credits(1, 1)))
	w.refuse(search, at(1, credits(1, 9)))
	w.Advance(period)
	w.take(search, at(1, credits(1, 9)))
	w.refuse(search, at(1, credits(1, 9)))
}

func holdsNothingAfterAnEndedContext(t *testing.T, w *world) {
	scope := w.orders()
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	decision, err := scope.Claim(ended, slot(1))
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v", err)
		}
	} else if decision.Granted != nil {
		w.withdraw(scope, *decision.Granted)
	}
	w.take(scope, slot(1))
}

// LC-007
func closes(t *testing.T, w *world) {
	scope := w.orders()
	grant := w.take(scope, slot(1))
	w.refuse(scope, slot(1))
	// Whoever waits has to learn that nothing will come, and asks again.
	refused := make(chan struct{}, 1)
	var calls atomic.Int64
	stop := scope.Notify(func() {
		if calls.Add(1) > 100 {
			return
		}
		scope.Snapshot()
		if _, err := scope.Claim(t.Context(), slot(1)); errors.Is(err, limitful.ErrClosed) {
			select {
			case refused <- struct{}{}:
			default:
			}
		}
	})
	defer stop()
	stream := w.Provider.Subscribe(1)
	w.Provider.Close()
	w.Provider.Close()
	<-w.Provider.Done()
	w.await(refused)
	for open := true; open; {
		_, open = w.event(stream)
	}
	if _, err := scope.Claim(t.Context(), slot(1)); !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("Claim after Close: %v", err)
	}
	w.release(scope, grant)
}

// SP-029, RDS-006
func sharesBetweenInstances(_ *testing.T, w *world) {
	peer := w.join()
	for name, claim := range map[string]func() limitful.SynchronizationClaim{
		"slots":   func() limitful.SynchronizationClaim { return slot(4) },
		"credits": func() limitful.SynchronizationClaim { return credits(1, 4) },
	} {
		here, there := w.Provider.Scope(name), peer.Scope(name)
		same := claim()
		w.take(here, same)
		w.take(there, same) // an ID belongs to its instance
		w.take(here, claim())
		w.take(there, claim())
		w.refuse(here, claim())
		w.refuse(there, claim())
	}
}

// SP-029
func staysExactUnderContention(t *testing.T, w *world) {
	const limit, askers = 10, 40
	peer := w.join()
	scopes := []limitful.SynchronizationScope{w.orders(), peer.Scope("orders")}
	var granted atomic.Int64
	var all sync.WaitGroup
	for i := range askers {
		all.Go(func() {
			decision, err := scopes[i%2].Claim(t.Context(), slot(limit))
			if err != nil {
				t.Errorf("Claim: %v", err)
			} else if decision.Granted != nil {
				granted.Add(1)
			}
		})
	}
	all.Wait()
	if got := granted.Load(); got != limit {
		t.Errorf("%d of %d claims granted, want %d", got, askers, limit)
	}
}

// LC-007, RDS-009
func freesAClosedInstance(t *testing.T, w *world) {
	peer := w.join()
	w.take(peer.Scope("orders"), slot(2))
	peer.Close()
	if live := w.Provider.Snapshot().LiveInstances; live != 1 {
		t.Errorf("%d live instances, want 1", live)
	}
	for range 2 {
		w.take(w.orders(), slot(2))
	}
}

// SP-022, RDS-008, RDS-024
func freesADeadInstance(t *testing.T, w *world) {
	if w.Crash == nil {
		t.Skip("the subject has no Crash")
	}
	peer := w.join()
	w.take(w.orders(), slot(4))
	for range 2 {
		w.take(peer.Scope("orders"), slot(4))
	}
	w.Crash(peer)
	if live := w.Provider.Snapshot().LiveInstances; live != 1 {
		t.Errorf("%d live instances, want 1", live)
	}
	for range 3 {
		w.take(w.orders(), slot(4))
	}
	w.refuse(w.orders(), slot(4)) // its own claim outlived the cleanup
}

// SP-010, SP-011, SP-018, SP-019, SP-030, RDS-010, RDS-011, RDS-014
func goesOnDuringAnOutage(t *testing.T, w *world) {
	if w.Outage == nil {
		t.Skip("the subject has no Outage")
	}
	peer := w.join()
	here, there := w.orders(), peer.Scope("orders")
	search, peerSearch := w.Provider.Scope("search"), peer.Scope("search")
	w.take(here, slot(4))
	notified := w.watch(here)
	health := w.Provider.Subscribe(16)
	defer health.Stop()

	w.Outage(true)
	w.await(notified)
	w.expect(health, limitful.Degraded)
	down := here.Snapshot()
	if !down.Degraded || down.LiveInstances != 2 || down.LimitDivisor != 2 {
		t.Errorf("snapshot during the outage: %+v", down)
	}
	during := w.take(here, slot(4))
	w.refuse(here, slot(4)) // the job that already runs counts
	w.take(search, credits(2, 4))
	w.refuse(search, credits(1, 4))

	w.Outage(false)
	w.expect(health, limitful.Reconciling, limitful.Recovered)
	if up := here.Snapshot(); up.Degraded || up.Reconciling {
		t.Errorf("snapshot after the recovery: %+v", up)
	}
	for range 2 {
		w.take(there, slot(4))
	}
	w.refuse(there, slot(4)) // grants made during the outage count everywhere
	w.take(peerSearch, credits(2, 4))
	w.refuse(peerSearch, credits(1, 4))
	w.release(here, during)
	w.take(here, slot(4))
}

// SP-018, RDS-012, RDS-013
func keepsItsPartDuringAnOutage(t *testing.T, w *world) {
	if w.Outage == nil {
		t.Skip("the subject has no Outage")
	}
	peer := w.join()
	w.Outage(true)
	w.take(w.orders(), slot(4))
	w.take(w.orders(), slot(4))
	peer.Close()
	w.Advance(period)
	if down := w.orders().Snapshot(); !down.Degraded || down.LimitDivisor < 2 {
		t.Errorf("snapshot after a peer has left during the outage: %+v", down)
	}
	w.refuse(w.orders(), slot(4))
}

// SP-021
func startsDuringAnOutage(t *testing.T, w *world) {
	if w.Outage == nil || w.Join == nil {
		t.Skip("the subject has no Outage or no Join")
	}
	w.Outage(true)
	started := w.Join()
	t.Cleanup(started.Close)
	scope := started.Scope("orders")
	if s := scope.Snapshot(); !s.Degraded || s.LiveInstances != 0 {
		t.Errorf("snapshot of an instance that never knew the others: %+v", s)
	}
	const limit = 4
	w.take(scope, slot(limit))
	granted := 1 // and up to the limit, or to a lower default of the provider
	for granted <= limit && w.ask(scope, slot(limit)).Granted != nil {
		granted++
	}
	if granted > limit {
		t.Errorf("more than %d slots", limit)
	}
}
