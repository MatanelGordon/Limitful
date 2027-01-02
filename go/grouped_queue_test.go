package limitful_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// laneOption is an option of both kinds of group with slots.
type laneOption interface {
	limitful.RateOption
	limitful.GroupOption
}

// throughGroups runs a case of the queue contract through one group of each
// grouping controller. The group has one slot and room for one queued job.
//
// DGC-026: a group changes nothing about the queue behind it.
func throughGroups(t *testing.T, options []laneOption, test func(t *testing.T, lane limitful.JobController)) {
	t.Run("static", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			all := []limitful.GroupOption{limitful.MaxQueued(1)}
			for _, o := range options {
				all = append(all, o)
			}
			c := newGrouped(t, []limitful.Group[string]{limitful.NewGroup("lane", 1, input("lane"), all...)})
			test(t, c.For("lane"))
			c.Close(limitful.Drain)
		})
	})
	t.Run("dynamic", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var all []limitful.RateOption
			for _, o := range options {
				all = append(all, o)
			}
			c := newTenants(t, limitful.ConcurrencyGroup(1, limitful.MaxQueued(1), all...), time.Minute, 1)
			test(t, c.For("lane"))
			c.Close(limitful.Drain)
		})
	})
}

// QA-001, QA-002, QA-003, QA-010, QA-011: the queue takes jobs up to its bound,
// then refuses the newcomer at once and keeps the queued one.
func TestGroupQueueRejects(t *testing.T) {
	throughGroups(t, nil, func(t *testing.T, lane limitful.JobController) {
		running := hold(t.Context(), lane)
		queued := submit(t.Context(), lane, nothing)
		synctest.Wait()
		wantRefusal(t, lane.Do(t.Context(), mustNotRun(t)), limitful.ErrQueueFull, "")
		running.finish(nil)
		wantNil(t, <-queued)
	})
}

// QA-004, QA-005, QA-007, QA-013: the room outside the queue is bounded, and a
// caller leaves it by entering the queue, by giving up or by its timeout.
func TestGroupWaitingRoom(t *testing.T) {
	options := []laneOption{
		limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(1), limitful.WithPreAdmissionTimeout(time.Minute),
	}
	throughGroups(t, options, func(t *testing.T, lane limitful.JobController) {
		running := hold(t.Context(), lane)
		queued := submit(t.Context(), lane, nothing)
		synctest.Wait()
		wantRefusal(t, <-submit(t.Context(), lane, mustNotRun(t)), limitful.ErrTimedOut, limitful.PreAdmission)

		ctx, leave := context.WithCancel(t.Context())
		outside := submit(ctx, lane, mustNotRun(t))
		synctest.Wait()
		wantRefusal(t, lane.Do(t.Context(), mustNotRun(t)), limitful.ErrWaitingRoomFull, "")
		leave()
		wantRefusal(t, <-outside, limitful.ErrCancelled, limitful.PreAdmission)

		admitted := submit(t.Context(), lane, nothing)
		synctest.Wait()
		running.finish(nil)
		wantNil(t, <-queued)
		wantNil(t, <-admitted)
	})
}

// QA-008, QA-009, QA-014, QA-015: a job that expires or is cancelled in the
// queue never runs, and a running one is told when its time is over.
func TestGroupTimeouts(t *testing.T) {
	options := []laneOption{limitful.WithQueueWaitTimeout(time.Minute), limitful.WithExecutionTimeout(time.Hour)}
	throughGroups(t, options, func(t *testing.T, lane limitful.JobController) {
		failed := errors.New("stopped")
		running := submit(t.Context(), lane, func(work context.Context) error { <-work.Done(); return failed })
		synctest.Wait()
		wantRefusal(t, lane.Do(t.Context(), mustNotRun(t)), limitful.ErrTimedOut, limitful.QueueWait)
		ctx, cancel := context.WithCancel(t.Context())
		queued := submit(ctx, lane, mustNotRun(t))
		synctest.Wait()
		cancel()
		wantRefusal(t, <-queued, limitful.ErrCancelled, limitful.Queued)
		err := <-running
		wantRefusal(t, err, limitful.ErrTimedOut, limitful.Execution)
		if !errors.Is(err, failed) {
			t.Errorf("%v has lost its cause", err)
		}
	})
}

// QA-021: a caller that leaves running work hears so at once, and the slot stays
// taken until the function returns.
// QA-023: without an execution timeout running work is never stopped.
func TestGroupCallerLeaves(t *testing.T) {
	throughGroups(t, nil, func(t *testing.T, lane limitful.JobController) {
		ctx, leave := context.WithCancel(t.Context())
		running := hold(ctx, lane)
		next := submit(t.Context(), lane, nothing)
		elapse(1000 * time.Hour)
		if err := running.work.Err(); err != nil {
			t.Errorf("stopped without a reason: %v", err)
		}
		leave()
		wantRefusal(t, <-running.outcome, limitful.ErrCancelled, limitful.Executing)
		synctest.Wait()
		wantRefusal(t, lane.Do(t.Context(), mustNotRun(t)), limitful.ErrQueueFull, "")
		running.finish(nil)
		wantNil(t, <-next)
	})
}

// JO-003, JO-008, JO-019, JO-020: job options mean the same in a group.
// JO-029: and so does deduplication.
func TestGroupJobOptions(t *testing.T) {
	throughGroups(t, nil, func(t *testing.T, lane limitful.JobController) {
		err := lane.DoWith(t.Context(), limitful.JobOptions{ID: "x", Cost: new(1)}, mustNotRun(t))
		wantRefusal(t, err, limitful.ErrInvalidJobOptions, "")
		if id := refusalOf(t, err).JobID; id != "x" {
			t.Errorf("job ID %q", id)
		}
		running := hold(t.Context(), lane)
		late := limitful.JobOptions{Deadline: time.Now().Add(time.Second)}
		wantRefusal(t, lane.DoWith(t.Context(), late, mustNotRun(t)), limitful.ErrTimedOut, limitful.QueueWait)

		once := limitful.WrapDo(lane, func(context.Context, string) error { return nil }, limitful.WithDeduplicateBy(sameKey))
		first := make(chan error, 1)
		go func() { first <- once(t.Context(), "a") }()
		synctest.Wait()
		wantRefusal(t, once(t.Context(), "a"), limitful.ErrAlreadyQueued, "")
		running.finish(nil)
		wantNil(t, <-first)
	})
}

// JO-031, JO-036: calls of a group can share a job, and the event about it names
// the group.
func TestGroupSharesJobs(t *testing.T) {
	for _, kind := range []string{"static", "dynamic"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				seen := &recorder{}
				var lane limitful.JobController
				var finish func(limitful.ShutdownMode)
				if kind == "static" {
					c := newGrouped(t, cardAndBank(1, 1), limitful.WithObserver(seen.observe))
					lane, finish = c.For("card"), c.Close
				} else {
					c := newTenants(t, slotsFor(1), time.Minute, 1, limitful.WithObserver(seen.observe))
					lane, finish = c.For("card"), c.Close
				}
				l := share(limitful.Named(lane, "lookup"))
				first, second := l.start(t.Context(), "k"), l.start(t.Context(), "k")
				l.release <- answer{value: "v"}
				wantAnswer(t, first, "v")
				wantAnswer(t, second, "v")
				finish(limitful.Drain)
				if n := l.runs.Load(); n != 1 {
					t.Errorf("%d runs for two calls that share", n)
				}
				joined := seen.of(limitful.CallCoalesced)
				if len(joined) != 1 || joined[0].Group != "card" || joined[0].TaskName != "lookup" {
					t.Errorf("unexpected events %+v", joined)
				}
			})
		})
	}
}

// QA-022: a static group without a bound of its own queues 1024 jobs.
func TestStaticGroupDefaultBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newGrouped(t, cardAndBank(1, 1))
		running := hold(t.Context(), c.For("card"))
		for range 1024 {
			submit(t.Context(), c.For("card"), nothing)
		}
		synctest.Wait()
		wantRefusal(t, c.For("card").Do(t.Context(), mustNotRun(t)), limitful.ErrQueueFull, "")
		wantNil(t, c.For("bank").Do(t.Context(), nothing))
		running.finish(nil)
		c.Close(limitful.Drain)
	})
}
