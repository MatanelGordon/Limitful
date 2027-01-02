package limitful_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// OB-001, OB-008: every submission is announced exactly once, with its stage,
// whether or not it ran.
func TestEveryOutcomeIsAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithMaxQueued(2), limitful.WithQueueWaitTimeout(3*time.Second),
			limitful.WithExecutionTimeout(10*time.Second), limitful.WithObserver(events.observe))
		id := func(name string) limitful.JobOptions { return limitful.JobOptions{ID: name} }
		ctx, cancel := context.WithCancel(t.Context())
		start := time.Now()

		submitWith(t.Context(), c, id("slow"), func(work context.Context) error {
			<-work.Done()
			return work.Err()
		})
		synctest.Wait()
		submitWith(ctx, c, id("cancelled"), mustNotRun(t))
		submitWith(t.Context(), c, id("expired"), mustNotRun(t))
		synctest.Wait()
		_ = c.DoWith(t.Context(), id("full"), mustNotRun(t))
		_ = c.DoWith(t.Context(), limitful.JobOptions{ID: "costly", Cost: new(1)}, mustNotRun(t))
		time.Sleep(time.Second)
		cancel()
		time.Sleep(8 * time.Second)
		submitWith(t.Context(), c, id("fine"), func(context.Context) error {
			time.Sleep(2 * time.Second)
			return nil
		})
		time.Sleep(2 * time.Second)
		submitWith(t.Context(), c, id("pending"), mustNotRun(t))
		synctest.Wait()
		c.Close(limitful.CancelPending)
		_ = c.DoWith(t.Context(), id("closed"), mustNotRun(t))

		type announcement struct {
			kind     error
			stage    limitful.Stage
			duration time.Duration
			at       time.Duration
		}
		want := map[string]announcement{
			"full":      {limitful.ErrQueueFull, "", 0, 0},
			"costly":    {limitful.ErrInvalidJobOptions, "", 0, 0},
			"cancelled": {limitful.ErrCancelled, limitful.Queued, time.Second, time.Second},
			"expired":   {limitful.ErrTimedOut, limitful.QueueWait, 3 * time.Second, 3 * time.Second},
			"slow":      {limitful.ErrTimedOut, limitful.Execution, 10 * time.Second, 10 * time.Second},
			"fine":      {limitful.ErrCancelled, limitful.Executing, time.Second, 11 * time.Second},
			"pending":   {limitful.ErrCancelled, limitful.Queued, 0, 11 * time.Second},
			"closed":    {limitful.ErrClosed, "", 0, 12 * time.Second},
		}
		got := events.of(limitful.ItemComplete)
		if len(got) != len(want) {
			t.Errorf("%d events for %d submissions", len(got), len(want))
		}
		for _, e := range got {
			w := want[e.JobID]
			if !errors.Is(e.Err, w.kind) || e.Stage != w.stage || e.Duration != w.duration ||
				e.OccurredAt.Sub(start) != w.at || e.ControllerID == "" {
				t.Errorf("%s: got %+v, want %+v", e.JobID, e, w)
			}
		}
	})
}

// A failure that no caller receives is announced as Failed. Giving up because
// the context ended is not a failure.
func TestFailureAfterTheCallerLeftIsAnnounced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 2, limitful.WithObserver(events.observe))
		ctx, cancel := context.WithCancel(t.Context())
		broken, polite := hold(ctx, c), hold(ctx, c)
		cancel()
		synctest.Wait()
		disk := errors.New("disk full")
		broken.finish(disk)
		polite.finish(polite.work.Err())
		c.Close(limitful.Drain)
		failed := events.of(limitful.Failed)
		if len(failed) != 1 || !errors.Is(failed[0].Err, disk) || failed[0].JobID == "" {
			t.Errorf("got %+v", failed)
		}
	})
}

// OB-002: nothing needs an observer; every other test without one proves it.
// OB-003: a panicking observer changes no outcome.
func TestPanickingObserverIsHarmless(t *testing.T) {
	c := newRate(t, 1, limitful.WithObserver(func(limitful.Event) { panic("observer") }))
	sub := c.Subscribe(4)
	wantNil(t, c.Do(t.Context(), nothing))
	c.Close(limitful.Drain)
	var kinds []limitful.EventKind
	for e := range sub.Events {
		kinds = append(kinds, e.Kind)
	}
	if len(kinds) != 2 || kinds[0] != limitful.ItemComplete || kinds[1] != limitful.Failed {
		t.Errorf("got %v", kinds)
	}
}

// OB-012: a full subscription drops and counts; the observer misses nothing.
// The stream ends after Close has delivered the last event.
func TestSubscriptionEndsWithTheController(t *testing.T) {
	var events recorder
	c := newRate(t, 1, limitful.WithObserver(events.observe))
	large, small := c.Subscribe(10), c.Subscribe(1)
	for range 5 {
		wantNil(t, c.Do(t.Context(), nothing))
	}
	c.Close(limitful.Drain)
	received := 0
	for range large.Events {
		received++
	}
	if received != 5 || small.Dropped() != 4 || len(events.of(limitful.ItemComplete)) != 5 {
		t.Errorf("received %d, dropped %d, observed %d",
			received, small.Dropped(), len(events.of(limitful.ItemComplete)))
	}
	if _, open := <-c.Subscribe(1).Events; open {
		t.Error("a stream opened after Close")
	}
}

// What happens during Close still reaches the subscriptions.
func TestSubscriptionSeesTheDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		stream := c.Subscribe(4)
		running := hold(t.Context(), c)
		closed := closing(c, limitful.Drain)
		running.finish(nil)
		<-closed
		seen := 0
		for range stream.Events {
			seen++
		}
		if seen != 1 {
			t.Errorf("%d events for the job that finished during Close", seen)
		}
	})
}

// The Duration of a job that is cancelled in the queue counts from its entry
// into the queue, not from its submission.
func TestQueuedDurationCountsFromTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithObserver(events.observe), limitful.WithMaxQueued(1),
			limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		front, leaveFront := context.WithCancel(t.Context())
		promoted, leavePromoted := context.WithCancel(t.Context())
		submit(front, c, mustNotRun(t))
		synctest.Wait()
		submitWith(promoted, c, limitful.JobOptions{ID: "promoted"}, mustNotRun(t))
		time.Sleep(time.Second)
		leaveFront() // the caller outside takes its place
		time.Sleep(2 * time.Second)
		leavePromoted()
		synctest.Wait()
		done := events.of(limitful.ItemComplete)
		if len(done) != 2 || done[1].JobID != "promoted" || done[1].Stage != limitful.Queued || done[1].Duration != 2*time.Second {
			t.Errorf("announced %+v", done)
		}
		running.finish(nil)
	})
}

// An observer may use the controller: events are never delivered under a lock.
func TestObserverMayUseTheController(t *testing.T) {
	var c *limitful.RateController
	depth := 0
	c = newRate(t, 1, limitful.WithObserver(func(limitful.Event) {
		if depth++; depth == 1 {
			_ = c.Snapshot()
			wantNil(t, c.Do(t.Context(), nothing))
		}
	}))
	defer c.Close(limitful.Drain)
	wantNil(t, c.Do(t.Context(), nothing))
	if depth != 2 {
		t.Errorf("%d events", depth)
	}
}
