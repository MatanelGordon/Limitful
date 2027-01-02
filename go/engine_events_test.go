package limitful_test

import (
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// The events about credits are delivered on the goroutine that caused them,
// while the job itself goes on. Close waits for them although the job is over,
// so an observer hears nothing after Close.
func TestCloseWaitsForLateEvents(t *testing.T) {
	for _, kind := range []limitful.EventKind{limitful.EligibilityDelayed, limitful.CreditsSpent} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				slow := make(chan struct{})
				var completed atomic.Int32
				c, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(),
					limitful.WithObserver(func(e limitful.Event) {
						switch {
						case e.Kind == kind && e.JobID == "late":
							<-slow
						case e.Kind == limitful.ItemComplete:
							completed.Add(1)
						}
					}))
				if err != nil {
					t.Fatal(err)
				}
				wantNil(t, c.Do(t.Context(), nothing))
				if kind == limitful.CreditsSpent {
					elapse(time.Second) // the next job starts on the goroutine of its caller
				}
				late := submitWith(t.Context(), c, limitful.JobOptions{ID: "late"}, nothing)
				elapse(time.Minute)
				if n := completed.Load(); n != 2 {
					t.Errorf("%d jobs completed, want both: the observer holds only one event back", n)
				}
				go c.Close(limitful.Drain)
				synctest.Wait()
				select {
				case <-c.Done():
					t.Error("closed while an observer still hears about a job")
				default:
				}
				close(slow)
				wantNil(t, <-late)
				<-c.Done()
			})
		})
	}
}

// Nor does an observer that leaves with such an event keep Close waiting.
func TestObserverOfLateEventsStrandsNobody(t *testing.T) {
	for _, kind := range []limitful.EventKind{limitful.EligibilityDelayed, limitful.CreditsSpent} {
		t.Run(kind.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, err := limitful.NewThroughputController(1, time.Second, limitful.FixedWindow(),
					limitful.WithObserver(leaveOnce(kind)))
				if err != nil {
					t.Fatal(err)
				}
				for range 2 {
					submit(t.Context(), c, nothing)
				}
				elapse(time.Minute)
				c.Close(limitful.Drain)
			})
		})
	}
}
