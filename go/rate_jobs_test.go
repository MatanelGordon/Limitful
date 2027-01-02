package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// JO-001, JO-002: every job option is optional, alone and together.
func TestEveryJobOptionIsOptional(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	soon := time.Now().Add(time.Hour)
	wantNil(t, c.Do(t.Context(), nothing))
	for _, job := range []limitful.JobOptions{
		{}, {ID: "a"}, {Priority: 3}, {Deadline: soon}, {ID: "a", Priority: -2, Deadline: soon},
	} {
		wantNil(t, c.DoWith(t.Context(), job, nothing))
	}
}

// JO-003: the caller's ID reaches events and errors and rejects no duplicate.
// JO-004: without one, events and errors still agree on a generated ID.
func TestJobIDsCorrelate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithMaxQueued(2), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		for range 2 {
			submitWith(t.Context(), c, limitful.JobOptions{ID: "invoice-4"}, nothing)
		}
		synctest.Wait()
		refusal := refusalOf(t, c.Do(t.Context(), mustNotRun(t)))
		running.finish(nil)
		synctest.Wait()

		completed := events.of(limitful.ItemComplete)
		if len(completed) != 4 {
			t.Fatalf("%d events", len(completed))
		}
		if id := completed[0].JobID; id == "" || id != refusal.JobID {
			t.Errorf("event %q, error %q", id, refusal.JobID)
		}
		callers, generated := 0, 0
		for _, e := range completed[1:] {
			switch e.JobID {
			case "invoice-4":
				callers++
			case "", refusal.JobID:
				t.Errorf("generated ID %q is not unique", e.JobID)
			default:
				generated++
			}
		}
		if callers != 2 || generated != 1 {
			t.Errorf("%d with the caller's ID, %d with a generated one", callers, generated)
		}
	})
}

// JO-006, JO-007, JO-008: a rate controller refuses any cost, even one.
func TestCostIsRefused(t *testing.T) {
	c := newRate(t, 10)
	defer c.Close(limitful.Drain)
	for _, cost := range []int{-1, 0, 1, 5, 11} {
		err := c.DoWith(t.Context(), limitful.JobOptions{Cost: new(cost)}, mustNotRun(t))
		wantRefusal(t, err, limitful.ErrInvalidJobOptions, "")
		if !strings.Contains(err.Error(), "Cost") {
			t.Errorf("%v does not name the cost", err)
		}
	}
}

// startOrder queues one job per priority behind a running one and returns the
// order in which they ran, as "priority/number".
func startOrder(t *testing.T, priorities []int) []string {
	t.Helper()
	var order []string
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		running := hold(t.Context(), c)
		for i, priority := range priorities {
			submitWith(t.Context(), c, limitful.JobOptions{Priority: priority}, func(context.Context) error {
				order = append(order, fmt.Sprintf("%d/%d", priority, i))
				return nil
			})
			synctest.Wait()
		}
		running.finish(nil)
		c.Close(limitful.Drain)
	})
	return order
}

// JO-009: priority orders the queue.
// JO-010: equal priorities start in submission order.
// JO-023: priorities beyond -5 and 5 count as those bounds.
func TestPriorityOrder(t *testing.T) {
	got := startOrder(t, []int{0, 9, 0, 5, -7, -5, 2})
	want := []string{"9/1", "5/3", "2/6", "0/0", "0/2", "-7/4", "-5/5"}
	if !slices.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

// JO-011: every eighth start goes to the oldest queued job of any priority.
func TestUrgentWorkCannotStarveTheRest(t *testing.T) {
	priorities := []int{-5, 0}
	for range 20 {
		priorities = append(priorities, 5)
	}
	got := startOrder(t, priorities)
	if got[7] != "-5/0" || got[15] != "0/1" {
		t.Errorf("starts 8 and 16 were %s and %s in %v", got[7], got[15], got)
	}
}

// JO-011: the eighth start looks at every band, not only at the lowest one.
func TestEighthStartGoesToTheOldestOfAnyBand(t *testing.T) {
	priorities := []int{0, -5}
	for range 8 {
		priorities = append(priorities, 5)
	}
	got := startOrder(t, priorities)
	if got[7] != "0/0" || got[9] != "-5/1" {
		t.Errorf("starts 8 and 10 were %s and %s in %v", got[7], got[9], got)
	}
}

// JO-009: an urgent job waits for a slot like any other.
// JO-012: an urgent job can be cancelled for good.
func TestPriorityBypassesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		ctx, cancel := context.WithCancel(t.Context())
		urgent := submitWith(ctx, c, limitful.JobOptions{Priority: 5}, mustNotRun(t))
		synctest.Wait()
		if s := c.Snapshot(); s.InFlight != 1 || s.Queued != 1 {
			t.Errorf("in flight %d, queued %d", s.InFlight, s.Queued)
		}
		err := c.DoWith(t.Context(), limitful.JobOptions{Priority: 5}, mustNotRun(t))
		wantRefusal(t, err, limitful.ErrQueueFull, "")
		cancel()
		wantRefusal(t, <-urgent, limitful.ErrCancelled, limitful.Queued)
		running.finish(nil)
	})
}

// JO-013: CanStartNow is true exactly while a job would start at once.
// JO-017: an estimate exists only when it is computed; a busy controller has none.
func TestAdmissionQueries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		check := func(when string, job limitful.JobOptions, want bool) {
			t.Helper()
			if got := c.CanStartNow(job); got != want {
				t.Errorf("%s: CanStartNow is %v", when, got)
			}
			estimate, ok := c.EstimatedStartAt(job)
			if ok != want {
				t.Errorf("%s: an estimate exists: %v", when, ok)
			}
			if ok && (estimate.Kind != limitful.EstimateComputed || !estimate.At.Equal(time.Now())) {
				t.Errorf("%s: estimate %+v", when, estimate)
			}
			if !ok && estimate != (limitful.StartEstimate{}) {
				t.Errorf("%s: a fabricated estimate %+v", when, estimate)
			}
		}
		now := limitful.JobOptions{Deadline: time.Now()}
		past := limitful.JobOptions{Deadline: time.Now().Add(-time.Nanosecond)}
		check("idle", limitful.JobOptions{}, true)
		check("deadline now", now, true)
		check("deadline passed", past, false)
		check("explicit cost", limitful.JobOptions{Cost: new(1)}, false)
		running := hold(t.Context(), c)
		check("busy", limitful.JobOptions{Priority: 5}, false)
		running.finish(nil)
		wantNil(t, <-running.outcome)
		check("idle again", limitful.JobOptions{}, true)
		c.Close(limitful.Drain)
		check("closed", limitful.JobOptions{}, false)
	})
}

func TestEstimateKindNames(t *testing.T) {
	for kind, want := range map[limitful.EstimateKind]string{
		limitful.EstimateComputed: "computed", limitful.EstimateStatistical: "statistical", 9: "estimate-kind(9)",
	} {
		if got := kind.String(); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
}

// JO-014, JO-028: queries and snapshots reserve nothing, so two callers may
// both hear yes while only one runs.
// JO-015: they change nothing.
func TestQueriesReserveNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		before := c.Snapshot()
		for range 2 {
			if !c.CanStartNow(limitful.JobOptions{}) {
				t.Error("a question took the slot")
			}
		}
		if after := c.Snapshot(); after != before {
			t.Errorf("a question changed %+v to %+v", before, after)
		}
		running := hold(t.Context(), c)
		second := submit(t.Context(), c, nothing)
		synctest.Wait()
		if len(second) != 0 {
			t.Error("two jobs ran on one slot")
		}
		running.finish(nil)
		wantNil(t, <-second)
	})
}

// JO-019: a deadline that might be met is accepted, and passes in the queue.
// JO-020: an expired job never starts.
func TestDeadlinePassesInTheQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithQueueWaitTimeout(time.Minute),
			limitful.WithOverflow(limitful.UnboundedWait))
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		start := time.Now()
		job := limitful.JobOptions{Deadline: start.Add(time.Second)}
		queued := submitWith(t.Context(), c, job, mustNotRun(t))
		synctest.Wait()
		outside := submitWith(t.Context(), c, limitful.JobOptions{Deadline: start.Add(time.Second / 2)}, mustNotRun(t))
		wantRefusal(t, <-outside, limitful.ErrTimedOut, limitful.PreAdmission)
		wantRefusal(t, <-queued, limitful.ErrTimedOut, limitful.QueueWait)
		if spent := time.Since(start); spent != time.Second {
			t.Errorf("expired after %v", spent)
		}
		running.finish(nil)
	})
}

// A deadline that has passed is a proof that the job cannot start in time.
func TestPassedDeadlineIsUnreachable(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	err := c.DoWith(t.Context(), limitful.JobOptions{Deadline: time.Now().Add(-time.Second)}, mustNotRun(t))
	wantRefusal(t, err, limitful.ErrDeadlineUnreachable, "")
}

// JO-022: work nobody waits for takes the same path and the same limits.
func TestUnattendedWorkIsLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		var m meter
		for range 20 {
			go func() {
				_ = c.Do(context.Background(), func(context.Context) error {
					m.during(func() { time.Sleep(time.Second) })
					return nil
				})
			}()
		}
		synctest.Wait()
		c.Close(limitful.Drain)
		if _, peak, runs := m.read(); peak != 2 || runs != 20 {
			t.Errorf("peak %d, runs %d", peak, runs)
		}
	})
}

// JO-027: the snapshot has the queue depth, the jobs in flight, the callers
// outside and the queued cost; TestSnapshotCountsEveryStage checks them together.
func TestOnlyQueuedJobsCountAsCost(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		if cost := c.Snapshot().QueuedCost; cost != 0 {
			t.Errorf("a running job counts as queued cost %d", cost)
		}
		ctx, cancel := context.WithCancel(t.Context())
		queued := submit(ctx, c, mustNotRun(t))
		synctest.Wait()
		if cost := c.Snapshot().QueuedCost; cost != 1 {
			t.Errorf("queued cost %d", cost)
		}
		cancel()
		if err := <-queued; !errors.Is(err, limitful.ErrCancelled) {
			t.Error(err)
		}
		if cost := c.Snapshot().QueuedCost; cost != 0 {
			t.Errorf("a cancelled job left cost %d", cost)
		}
		running.finish(nil)
	})
}
