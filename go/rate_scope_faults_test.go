package limitful_test

import (
	"errors"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// The outcome of one job and the claim for the next one, or the release of its
// own, can follow from the same change. An observer that leaves at the outcome
// must not take them with it.
func TestObserverThatLeavesAtAnOutcomeLosesNoClaim(t *testing.T) {
	bubble("release", t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		first, second := submit(t.Context(), c, nothing), submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		synctest.Wait()
		scope.wantBack(t, 1, 0)
		(<-scope.questions).grant()
		wantNil(t, settled(t, first))
		wantNil(t, settled(t, second))
		c.Close(limitful.Drain)
	})
	bubble("next claim", t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithClock(stoppedTimers{}),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
		expired := submit(t.Context(), c, mustNotRun(t))
		q := <-scope.questions
		time.Sleep(time.Second + 1)
		next := submit(t.Context(), c, nothing)
		synctest.Wait()
		q.deny(0) // settles one job and asks about the other
		wantRefusal(t, settled(t, expired), limitful.ErrTimedOut, limitful.QueueWait)
		if n := scope.open(); n != 1 {
			t.Fatalf("%d claims for the next job", n)
		}
		(<-scope.questions).grant()
		wantNil(t, settled(t, next))
		c.Close(limitful.Drain)
	})
}

// LC-007: whatever a scope does when the controller leaves it, Close ends.
func TestCloseSurvivesABrokenScope(t *testing.T) {
	for name, stopping := range map[string]func(){
		"panic":  func() { panic("broken") },
		"goexit": runtime.Goexit,
	} {
		bubble(name, t, func(t *testing.T) {
			scope := newManualScope()
			scope.stopping = stopping
			c := newRate(t, 1, limitful.WithSynchronization(scope))
			stream := c.Subscribe(1)
			go c.Close(limitful.Drain)
			synctest.Wait()
			select {
			case <-c.Done():
			default:
				t.Fatal("the shutdown never ends")
			}
			if e, ok := <-stream.Events; ok != (name == "panic") || ok && !errors.As(e.Err, new(*limitful.PanicError)) {
				t.Errorf("got %+v", e)
			}
		})
	}
}

type blindScope struct{ *manualScope }

func (blindScope) Snapshot() limitful.ProviderSnapshot { panic("broken") }

// A scope that cannot tell its health still decides about the jobs.
func TestScopeWithoutHealthKeepsDeciding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var seen recorder
		scope := blindScope{newManualScope()}
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(seen.observe))
		done := submit(t.Context(), c, nothing)
		(<-scope.questions).grant()
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
		if failed := seen.of(limitful.Failed); len(failed) != 1 || !errors.As(failed[0].Err, new(*limitful.PanicError)) {
			t.Errorf("events %+v", failed)
		}
	})
}

// The health is announced by the first caller. An observer that is slow about it
// or submits a job itself holds up nobody else.
func TestFirstJobsDoNotWaitForTheAnnouncementOfAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		scope.health = limitful.ProviderSnapshot{LiveInstances: 2, LimitDivisor: 2, Degraded: true}
		var c *limitful.RateController
		c = newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.Degraded {
				if err := c.Do(t.Context(), nothing); err != nil {
					t.Error(err)
				}
			}
		}))
		done := submit(t.Context(), c, nothing)
		for range 2 {
			if scope.open() != 1 {
				t.Fatal("no claim")
			}
			(<-scope.questions).grant()
		}
		wantNil(t, settled(t, done))
		c.Close(limitful.Drain)
	})
}

// A job the scope is asked about does not take the other free slots.
func TestCanStartNowBesideAClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		c := newRate(t, 2, limitful.WithSynchronization(scope))
		var accepted []<-chan error
		for _, want := range []bool{true, true, false} {
			if got := c.CanStartNow(limitful.JobOptions{}); got != want {
				t.Errorf("with %d claims: %v, want %v", len(accepted), got, want)
			}
			if want {
				accepted = append(accepted, submit(t.Context(), c, nothing))
				synctest.Wait()
			}
		}
		for _, done := range accepted {
			(<-scope.questions).grant()
			defer func() { wantNil(t, <-done) }()
		}
		c.Close(limitful.Drain)
	})
}

// OB-001, SP-010: Close returns after the health has been announced, and nothing
// is announced later, not even by a notification that was under way.
func TestCloseWaitsForTheAnnouncementOfAnOutage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		scope := newManualScope()
		slow := make(chan struct{})
		var closed atomic.Bool
		announced := 0
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(func(limitful.Event) {
			if announced++; closed.Load() {
				t.Error("the observer was called after Close")
			}
			<-slow
		}))
		changed := scope.watchers[0]
		go scope.become(limitful.ProviderSnapshot{LimitDivisor: 2, Degraded: true})
		synctest.Wait()
		returned := closingAny(c, limitful.Drain)
		if isClosed(returned) {
			t.Error("Close returned while the observer was still told of the outage")
		}
		close(slow)
		<-returned
		closed.Store(true)
		scope.health = limitful.ProviderSnapshot{}
		changed()
		if announced != 1 {
			t.Errorf("%d events, want one", announced)
		}
	})
}
