package limitful_test

import (
	"math/rand/v2"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// JO-013, JO-016: the estimate is the exact start of a job that is submitted
// next, whatever is ahead of it: other costs and priorities, fair turns, jobs
// that time out first.
func TestEstimateIsTheStartOfTheNextJob(t *testing.T) {
	for seed := range uint64(300) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 7))
			strategy := []limitful.ThroughputStrategy{
				limitful.FixedWindow(), limitful.SlidingWindow(), limitful.TokenBucket(4),
			}[random.IntN(3)]
			options := []limitful.ThroughputOption{limitful.WithSmooth(random.IntN(2) == 0)}
			if random.IntN(2) == 0 {
				options = append(options, limitful.WithQuota(limitful.RefillQuota(4, 1+random.IntN(2), 300*ms)))
			}
			if random.IntN(2) == 0 {
				options = append(options, limitful.WithMinimumStartSpacing(70*ms))
			}
			c := newThroughput(t, 4, time.Second, strategy, options...)
			defer c.Close(limitful.Drain)
			job := func() limitful.JobOptions {
				return limitful.JobOptions{Cost: new(1 + random.IntN(4)), Priority: random.IntN(5) - 2}
			}
			d := newDiary()
			for range random.IntN(20) {
				ahead := job()
				if random.IntN(3) == 0 {
					ahead.Deadline = time.Now().Add(time.Duration(2000+random.IntN(4000)) * ms)
				}
				submitWith(t.Context(), c, ahead, nothing)
				synctest.Wait()
				<-time.After(time.Duration(random.IntN(60)) * ms)
			}
			synctest.Wait()
			last := job()
			estimate, ok := c.EstimatedStartAt(last)
			if !ok || estimate.Kind != limitful.EstimateComputed {
				t.Fatalf("seed %d: got %+v, %v", seed, estimate, ok)
			}
			if now := c.CanStartNow(last); now != estimate.At.Equal(time.Now()) {
				t.Errorf("seed %d: can start now is %v, but the estimate is %v away", seed, now, time.Until(estimate.At))
			}
			wantNil(t, <-d.enqueue(t, c, "last", last))
			d.wantTimes(t, estimate.At.Sub(d.began))
		})
	}
}

// Nothing is estimated that is not known.
func TestEstimateIsAbsentWhenUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 2, time.Second, limitful.FixedWindow(),
			limitful.WithMaxQueued(2), limitful.WithQuota(limitful.ManualQuota(2)))
		want := func(when string, known bool, job limitful.JobOptions) {
			t.Helper()
			if got, ok := c.EstimatedStartAt(job); ok != known {
				t.Errorf("%s: got %+v, %v", when, got, ok)
			}
		}
		want("idle", true, limitful.JobOptions{})
		wantNil(t, c.DoWith(t.Context(), limitful.JobOptions{Cost: new(2)}, nothing))
		want("empty manual quota", false, limitful.JobOptions{})
		wantNil(t, c.AdjustQuota(1))
		want("credit for one", true, limitful.JobOptions{})
		want("credit for one", false, limitful.JobOptions{Cost: new(2)})

		// A job that waits for credits nobody promised gives way in time.
		blocking := limitful.JobOptions{Cost: new(2), Deadline: time.Now().Add(3 * time.Second)}
		blocked := submitWith(t.Context(), c, blocking, mustNotRun(t))
		synctest.Wait()
		if got, ok := c.EstimatedStartAt(limitful.JobOptions{}); !ok || !got.At.Equal(blocking.Deadline) {
			t.Errorf("behind a job that times out: got %+v, %v, want %v", got, ok, blocking.Deadline)
		}
		go c.Close(limitful.Drain)
		wantRefusal(t, <-blocked, limitful.ErrTimedOut, limitful.QueueWait)
		<-c.Done()
	})
}

// Time alone would let the next job start, but it would not be taken in.
func TestEstimateIsAbsentWithoutAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow(), limitful.WithMaxQueued(2))
		want := func(when string, known bool) {
			t.Helper()
			for _, job := range []limitful.JobOptions{{}, {Priority: 5}} {
				if got, ok := c.EstimatedStartAt(job); ok != known {
					t.Errorf("%s: got %+v, %v", when, got, ok)
				}
				if c.CanStartNow(job) {
					t.Errorf("%s: says that the job can start", when)
				}
			}
		}
		wantNil(t, c.Do(t.Context(), nothing))
		first := submit(t.Context(), c, nothing)
		synctest.Wait()
		want("room for one", true)
		second := submit(t.Context(), c, nothing)
		synctest.Wait()
		want("full queue", false)
		wantNil(t, <-first)
		want("room again", true)
		go c.Close(limitful.Drain)
		synctest.Wait()
		want("closing", false)
		wantNil(t, <-second)
		<-c.Done()
		<-time.After(time.Hour)
		want("closed", false)
	})
}

// JO-013: a job whose own deadline has passed cannot start now.
func TestThroughputCannotStartAfterTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow())
		defer c.Close(limitful.Drain)
		if c.CanStartNow(limitful.JobOptions{Deadline: time.Now().Add(-1)}) {
			t.Error("says yes after the deadline")
		}
		if !c.CanStartNow(limitful.JobOptions{Deadline: time.Now()}) {
			t.Error("says no at the deadline, which still counts")
		}
	})
}

// JO-014: an answer reserves nothing.
func TestThroughputQueriesReserveNothing(t *testing.T) {
	c := newThroughput(t, 1, time.Hour, limitful.SlidingWindow())
	defer c.Close(limitful.Drain)
	for range 3 {
		if _, ok := c.EstimatedStartAt(limitful.JobOptions{}); !ok || !c.CanStartNow(limitful.JobOptions{}) {
			t.Fatal("asking took the credit")
		}
	}
	wantNil(t, c.Do(t.Context(), nothing))
	if c.CanStartNow(limitful.JobOptions{}) {
		t.Error("a start left the credit")
	}
}

// An estimate behind a very long queue is unknown rather than slow.
func TestEstimateLooksAheadOnlySoFar(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const far = 512
		c := newThroughput(t, 1, time.Second, limitful.FixedWindow(), limitful.WithMaxQueued(2*far))
		defer c.Close(limitful.CancelPending)
		wantNil(t, c.Do(t.Context(), nothing))
		for range far {
			submit(t.Context(), c, nothing)
		}
		synctest.Wait()
		want := time.Now().Add((far + 1) * time.Second)
		if got, ok := c.EstimatedStartAt(limitful.JobOptions{}); !ok || !got.At.Equal(want) {
			t.Errorf("got %+v, %v behind %d jobs, want %v", got, ok, far, want)
		}
		submit(t.Context(), c, nothing)
		synctest.Wait()
		if got, ok := c.EstimatedStartAt(limitful.JobOptions{}); ok {
			t.Errorf("got %+v behind %d jobs", got, far+1)
		}
		if _, ok := c.EstimatedStartAt(limitful.JobOptions{Priority: 1}); !ok {
			t.Error("no estimate for a job near the front")
		}
	})
}
