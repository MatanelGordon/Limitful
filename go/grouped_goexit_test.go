package limitful_test

import (
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// A shutdown completes although an observer on the goroutine of Close leaves
// through runtime.Goexit.
func TestGroupedCloseSurvivesItsObserver(t *testing.T) {
	type groups interface {
		Close(limitful.ShutdownMode)
		Done() <-chan struct{}
	}
	for name, build := range map[string]func(t *testing.T, observer limitful.ObservedOption) (groups, limitful.Controller){
		"static": func(t *testing.T, observer limitful.ObservedOption) (groups, limitful.Controller) {
			c := newGrouped(t, cardAndBank(1, 1), observer)
			return c, c.For("card")
		},
		"dynamic": func(t *testing.T, observer limitful.ObservedOption) (groups, limitful.Controller) {
			c := newTenants(t, slotsFor(1), time.Minute, 1, observer)
			return c, c.For("card")
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, card := build(t, limitful.WithObserver(leaveOnce(limitful.ItemComplete)))
				running := hold(t.Context(), card)
				queued := submit(t.Context(), card, mustNotRun(t))
				synctest.Wait()
				go c.Close(limitful.CancelPending) // never returns to its caller
				wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
				wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
				synctest.Wait()
				select {
				case <-c.Done():
					t.Error("closed while a function runs")
				default:
				}
				running.finish(nil)
				<-c.Done()
				c.Close(limitful.Drain) // and a later call returns
			})
		})
	}
}
