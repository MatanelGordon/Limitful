package limitful_test

import (
	"math"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

func TestManualQuotaChangesOnlyByAdjustment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 100, time.Second, limitful.FixedWindow(),
			limitful.WithQuota(limitful.ManualQuota(1)), limitful.WithObserver(events.observe))
		d := newDiary()
		d.enqueue(t, c, "a", limitful.JobOptions{})
		b := d.enqueue(t, c, "b", limitful.JobOptions{Cost: new(3)})
		<-time.After(time.Hour)
		d.wantNames(t, "a")
		wantNil(t, c.AdjustQuota(2)) // not enough yet
		synctest.Wait()
		d.wantNames(t, "a")

		// A drain may need an adjustment, so it still works.
		go c.Close(limitful.Drain)
		synctest.Wait()
		wantNil(t, c.AdjustQuota(2))
		wantNil(t, <-b)
		<-c.Done()
		d.wantNames(t, "a", "b")
		wantRefusal(t, c.AdjustQuota(1), limitful.ErrClosed, "")

		adjusted := events.of(limitful.QuotaAdjusted)
		if len(adjusted) != 2 || adjusted[0].Previous != 0 || adjusted[0].Current != 2 ||
			adjusted[1].Previous != 2 || adjusted[1].Current != 4 {
			t.Errorf("adjustments announced as %+v", adjusted)
		}
	})
}

func TestAdjustQuotaIsAllOrNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 100, time.Second, limitful.FixedWindow(),
			limitful.WithQuota(limitful.RefillQuota(5, 1, time.Hour)), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		for _, delta := range []int{-6, math.MinInt} {
			wantRefusal(t, c.AdjustQuota(delta), limitful.ErrInvalidConfig, "")
		}
		if !c.CanStartNow(limitful.JobOptions{Cost: new(5)}) {
			t.Error("a refused change took credits")
		}
		for _, delta := range []int{0, 1, math.MaxInt} { // it is full already
			wantNil(t, c.AdjustQuota(delta))
		}
		if n := len(events.of(limitful.QuotaAdjusted)); n != 0 {
			t.Errorf("%d adjustments announced, none happened", n)
		}
		wantNil(t, c.AdjustQuota(-5))
		if c.CanStartNow(limitful.JobOptions{}) {
			t.Error("an empty quota lets a job start")
		}
	})
}

func TestAdjustQuotaNeedsAQuota(t *testing.T) {
	c := newThroughput(t, 1, time.Second, limitful.FixedWindow())
	defer c.Close(limitful.Drain)
	wantRefusal(t, c.AdjustQuota(1), limitful.ErrInvalidConfig, "")
}

// Jobs that one addition starts together announce what each of them left in the
// order of their starts, so the last event is right.
func TestCreditsAreAnnouncedInTheOrderOfTheStarts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const jobs = 50
		var events recorder
		c := newThroughput(t, 1000, time.Hour, limitful.FixedWindow(),
			limitful.WithQuota(limitful.ManualQuota(0)), limitful.WithObserver(events.observe))
		for range jobs {
			submit(t.Context(), c, nothing)
		}
		synctest.Wait()
		wantNil(t, c.AdjustQuota(jobs))
		c.Close(limitful.Drain)
		spent := events.of(limitful.CreditsSpent)
		if len(spent) != jobs {
			t.Fatalf("%d starts announced, want %d", len(spent), jobs)
		}
		for i, e := range spent {
			if want := jobs - 1 - i; e.Current != want {
				t.Fatalf("start %d left %d credits, want %d", i, e.Current, want)
			}
		}
	})
}

// A delay that only AdjustQuota can end has no known length. Every other one is
// positive.
func TestUnknownDelayIsZero(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow(),
			limitful.WithQuota(limitful.ManualQuota(2)), limitful.WithObserver(events.observe))
		defer c.Close(limitful.CancelPending)
		for range 3 {
			submit(t.Context(), c, nothing)
			synctest.Wait()
		}
		<-time.After(time.Hour)
		delayed := events.of(limitful.EligibilityDelayed)
		if len(delayed) != 2 || delayed[0].Duration != time.Second || delayed[1].Duration != 0 {
			t.Errorf("delays announced as %+v, want one second and an unknown one", delayed)
		}
	})
}
