package limitful_test

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// OB-001, OB-008: every item is announced exactly once, whether or not it ran,
// before its caller is released.
func TestEveryItemIsAnnounced(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var events recorder
		a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithMaxQueued(3),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithObserver(events.observe))
		ctx, cancel := context.WithCancel(t.Context())
		ran := enqueue(t, a, 1)
		gone := enqueueWith(ctx, t, a, 2)
		late := enqueue(t, a, 3)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, gone)
		pass(time.Second)
		wantRefusals(t, limitful.ErrTimedOut, limitful.QueueWait, late...)
		pending := enqueue(t, a, 4, 5, 6)
		_, full := a.Enqueue(t.Context(), 7)
		closed := closingAny(a, limitful.CancelPending)
		d.call(t, 0).succeed()
		<-closed
		_, refused := a.Enqueue(t.Context(), 8)

		var want []error
		for _, r := range append(append(append(ran, late...), gone), pending...) {
			_, err := r.Result()
			want = append(want, err)
		}
		want = append(want, full, refused)
		got := events.of(limitful.ItemComplete)
		if len(got) != len(want) {
			t.Fatalf("%d announcements for %d items", len(got), len(want))
		}
		ids := map[string]bool{}
		for _, e := range got {
			refusal := refusalOf(t, e.Err)
			if e.JobID == "" || ids[e.JobID] || e.JobID != refusal.JobID || e.Stage != refusal.Stage || e.ControllerID == "" {
				t.Errorf("unexpected announcement %+v", e)
			}
			ids[e.JobID] = true
			found := false
			for _, err := range want {
				found = found || err == e.Err
			}
			if !found {
				t.Errorf("no caller got %v", e.Err)
			}
		}
	})
}

// OB-001: a batch that closes at its bound is announced before it runs, and so
// is the item that did not fit.
func TestBatchEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		var events recorder
		a := newWeightedBy(t, itself, limitful.OverMaxReject, d.batch, 10, time.Minute, hooks{}, limitful.WithObserver(events.observe))
		enqueue(t, a, 4, 5)
		if n := len(events.of(limitful.MaxBatch)) + len(events.of(limitful.BatchExceeded)); n != 0 {
			t.Errorf("%d events before the bound", n)
		}
		enqueue(t, a, 3)
		full, exceeded := events.of(limitful.MaxBatch), events.of(limitful.BatchExceeded)
		if len(full) != 1 || full[0].BatchID == "" || full[0].Size != 2 || full[0].Weight != 9 {
			t.Errorf("max batch: %+v", full)
		}
		if len(exceeded) != 1 || exceeded[0].BatchID != full[0].BatchID || exceeded[0].JobID == "" || exceeded[0].Size != 2 || exceeded[0].Weight != 9 {
			t.Errorf("batch exceeded: %+v", exceeded)
		}
		d.call(t, 0).succeed()
		d.call(t, 1).succeed()
		a.Close(limitful.Drain)
		if n := len(events.of(limitful.MaxBatch)); n != 1 {
			t.Errorf("a partial batch counts as full: %d events", n)
		}
	})
}

// An error that no caller is left to receive is an event.
func TestErrorsWithoutACallerAreEvents(t *testing.T) {
	down, refused := errors.New("database is down"), errors.New("duplicate row")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var events recorder
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithObserver(events.observe))
		defer a.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		enqueueWith(ctx, t, a, 1)
		enqueueWith(ctx, t, a, 2)
		d.call(t, 0)
		cancel()
		d.call(t, 0).answer(nil, down)
		failures := events.of(limitful.Failed)
		if len(failures) != 1 || !errors.Is(failures[0].Err, down) || failures[0].BatchID == "" {
			t.Errorf("after a failed batch: %+v", failures)
		}

		ctx, cancel = context.WithCancel(t.Context())
		enqueueWith(ctx, t, a, 1)
		enqueue(t, a, 2)
		d.call(t, 1)
		cancel()
		d.call(t, 1).answer(outcomes{{Err: refused}, {Value: 2}}, nil)
		failures = events.of(limitful.Failed)
		if len(failures) != 2 || !errors.Is(failures[1].Err, refused) || failures[1].JobID == "" {
			t.Errorf("after a failed item: %+v", failures)
		}

		enqueue(t, a, 1, 2)
		d.call(t, 2).answer(nil, down)
		if n := len(events.of(limitful.Failed)); n != 2 {
			t.Error("an error that the callers got was announced as lost")
		}
	})
}

// OB-002, OB-003, OB-012: subscriptions and a panicking observer never affect
// the outcomes, and Close ends the stream after the last event.
func TestAccumulatorSubscription(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		a := build(t, tenfold, 2, time.Minute, hooks{}, limitful.WithObserver(func(limitful.Event) { panic("boom") }))
		all, one := a.Subscribe(100), a.Subscribe(1)
		receipts := enqueue(t, a, 1, 2, 3)
		a.Close(limitful.Drain)
		wantValues(t, receipts, 10, 20, 30)
		complete := 0
		for e := range all.Events {
			if e.Kind == limitful.ItemComplete {
				complete++
			}
		}
		if complete != 3 || all.Dropped() != 0 || one.Dropped() == 0 {
			t.Errorf("%d items announced, dropped %d and %d", complete, all.Dropped(), one.Dropped())
		}
	})
}

// OB-004, OB-005: a snapshot describes the moment and does not change later.
func TestBatchSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		a, err := limitful.NewAsyncAccumulator(d.batch, 2, time.Minute,
			limitful.WithMaxQueued(3), limitful.WithOverflow(limitful.UnboundedWait))
		if err != nil {
			t.Fatal(err)
		}
		if got := a.Snapshot(); got != (limitful.BatchSnapshot{}) {
			t.Errorf("idle: %+v", got)
		}
		enqueue(t, a, 1)
		gathering := a.Snapshot()
		ctx, cancel := context.WithCancel(t.Context())
		enqueueWith(ctx, t, a, 2)
		enqueue(t, a, 3, 4, 5)
		go func() { _, _ = a.Submit(t.Context(), 6) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		busy := limitful.BatchSnapshot{
			QueueSnapshot: limitful.QueueSnapshot{InFlight: 2, Queued: 3, Waiting: 1, QueuedCost: 3},
			BatchSize:     2, InFlightBatches: 1,
		}
		if got := a.Snapshot(); got != busy {
			t.Errorf("busy: %+v, want %+v", got, busy)
		}
		if gathering.Queued != 1 || gathering.BatchSize != 1 || gathering.InFlight != 0 {
			t.Errorf("gathering: %+v", gathering)
		}
		for i := range 3 {
			d.call(t, i).succeed()
		}
		a.Close(limitful.Drain)
		if got := a.Snapshot(); got != (limitful.BatchSnapshot{}) {
			t.Errorf("closed: %+v", got)
		}
	})
}

// AA-017, AA-020, QA-010, QA-012, QA-017, WAA-003, WAA-009: under random load,
// with callers, timers and a shutdown competing, every item gets exactly one
// outcome, runs at most once and only if its caller can know it, and no batch
// breaks a limit.
func TestRandomLoad(t *testing.T) {
	for seed := range uint64(40) {
		synctest.Test(t, func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 9)) // used only by the test's own goroutine
			durations := make([]time.Duration, 300)
			for i := range durations {
				durations[i] = time.Duration(random.IntN(30)) * time.Millisecond
			}
			const maxWeight, maxQueued, slots = 20, 30, 3
			weight := func(item int) int { return item%23 + 1 }

			var mu sync.Mutex
			ran := map[int]int{}
			var load meter
			batch := func(_ context.Context, items []int) (outcomes, error) {
				var out outcomes
				load.during(func() {
					total := 0
					mu.Lock()
					for _, item := range items {
						ran[item]++
						total += weight(item)
					}
					mu.Unlock()
					if total > maxWeight && len(items) > 1 {
						t.Errorf("seed %d: a batch of %d items weighs %d", seed, len(items), total)
					}
					<-time.After(durations[items[0]])
					out = timesTen(items)
				})
				return out, nil
			}
			options := []limitful.BatchOption{
				limitful.WithMaxQueued(maxQueued), limitful.WithMaxConcurrentBatches(slots),
				limitful.WithQueueWaitTimeout(40 * time.Millisecond), limitful.WithBatchExecutionTimeout(25 * time.Millisecond),
				limitful.WithOverflow(limitful.Wait), limitful.WithMaxWaiting(20),
			}
			if seed%2 == 0 {
				c := newRate(t, 2)
				defer c.Close(limitful.Drain)
				options = append(options, limitful.WithController(c))
			}
			a := newWeightedBy(t, weight, limitful.OverMaxRunAlone, batch, maxWeight, 5*time.Millisecond, hooks{}, options...)

			results := make([]error, 300)
			var group sync.WaitGroup
			for item := range results {
				patience := time.Hour
				if random.IntN(4) == 0 {
					patience = time.Duration(random.IntN(50)) * time.Millisecond
				}
				group.Go(func() {
					ctx, cancel := context.WithTimeout(t.Context(), patience)
					defer cancel()
					value, err := a.Submit(ctx, item)
					if err == nil && value != item*10 {
						t.Errorf("seed %d: item %d got %d", seed, item, value)
					}
					results[item] = err
				})
				if random.IntN(3) == 0 {
					pause := time.Duration(random.IntN(4)) * time.Millisecond
					<-time.After(pause)
				}
				if n := a.Snapshot().Queued; n > maxQueued {
					t.Errorf("seed %d: %d items queued", seed, n)
				}
			}
			a.Close(limitful.ShutdownMode(seed % 3 % 2))
			group.Wait()
			for item, err := range results {
				started := err == nil
				if err != nil {
					stage := refusalOf(t, err).Stage
					started = stage == limitful.Execution || stage == limitful.Executing
				}
				if want := map[bool]int{true: 1}[started]; ran[item] != want {
					t.Errorf("seed %d: item %d ran %d times and got %v", seed, item, ran[item], err)
				}
			}
			if _, peak, _ := load.read(); peak > slots {
				t.Errorf("seed %d: %d batches at once", seed, peak)
			}
		})
	}
}

// A function that only reports the end of its context after a shutdown says
// nothing new. Any other late error is announced.
func TestLateErrorsAfterAShutdown(t *testing.T) {
	down := errors.New("database is down")
	for _, quiet := range []bool{true, false} {
		forBoth(t, func(t *testing.T, build builder) {
			var d desk
			var events recorder
			a := build(t, d.batch, 1, time.Minute, hooks{}, limitful.WithObserver(events.observe))
			enqueue(t, a, 1)
			call := d.call(t, 0)
			closed := closingAny(a, limitful.CancelPending)
			late, want := down, 1
			if quiet {
				late, want = call.ctx.Err(), 0
			}
			call.answer(nil, late)
			<-closed
			if got := events.of(limitful.Failed); len(got) != want {
				t.Errorf("after %v: %+v", late, got)
			}
		})
	}
}

// The message of a broken contract says what is wrong, without the keys.
func TestContractViolationsExplainThemselves(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		short := func(context.Context, []int) (outcomes, error) { return make(outcomes, 1), nil }
		a := newPlain(t, short, 2, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		_, err := enqueue(t, a, 1, 2)[0].Result()
		if want := "the batch function returned 1 outcomes for 2 items"; !strings.Contains(err.Error(), want) {
			t.Errorf("got %q, want %q in it", err, want)
		}
		b := newPlain(t, func(context.Context, []int) (outcomes, error) { return outcomes{{Key: "secret"}}, nil },
			1, time.Minute, hooks{InputKey: parity})
		defer b.Close(limitful.Drain)
		_, err = enqueue(t, b, 1)[0].Result()
		if !strings.Contains(err.Error(), "outcome 1 of 1 has a key that no item has") || strings.Contains(err.Error(), "secret") {
			t.Errorf("got %q", err)
		}
	})
}

// OB-001: what an observer hears comes before its effect: the full batch before
// its function is called, and an outcome before any caller of the batch has it.
func TestEventsComeBeforeTheirEffects(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		heard := make(chan struct{})
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithObserver(func(e limitful.Event) {
			switch e.Kind {
			case limitful.MaxBatch:
				d.wantBatches(t) // once nothing moves any more
			case limitful.ItemComplete:
				<-heard
			}
		}))
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1, 2)
		d.call(t, 0).succeed()
		wantOpen(t, receipts...)
		heard <- struct{}{}
		wantOpen(t, receipts...)
		close(heard)
		wantValues(t, receipts, 10, 20)
	})
}

// OB-001: the event of an item says where its batch waited when the controller
// refused it. A function that ran and returned the refusal of another controller
// has the same error and no stage.
func TestRefusedBatchNamesItsStage(t *testing.T) {
	refusal := func(kind error, stage limitful.Stage) error { return &limitful.Error{Kind: kind, Stage: stage} }
	for name, test := range map[string]struct {
		refused error
		runs    bool
		want    limitful.Stage
	}{
		"queue full":                 {refusal(limitful.ErrQueueFull, ""), false, limitful.Queued},
		"deadline unreachable":       {refusal(limitful.ErrDeadlineUnreachable, ""), false, limitful.Queued},
		"queue wait":                 {refusal(limitful.ErrTimedOut, limitful.QueueWait), false, limitful.QueueWait},
		"pre-admission":              {refusal(limitful.ErrTimedOut, limitful.PreAdmission), false, limitful.PreAdmission},
		"cancelled in the queue":     {refusal(limitful.ErrCancelled, limitful.Queued), false, limitful.Queued},
		"wrongly said to have run":   {refusal(limitful.ErrCancelled, limitful.Executing), false, limitful.Queued},
		"an application's own error": {errors.New("refused"), false, limitful.Queued},
		"returned by the function":   {refusal(limitful.ErrQueueFull, ""), true, ""},
		"timeout in the function":    {refusal(limitful.ErrTimedOut, limitful.QueueWait), true, ""},
	} {
		t.Run(name, func(t *testing.T) {
			forBoth(t, func(t *testing.T, build builder) {
				var events recorder
				c := controllerFunc(func(ctx context.Context, fn func(context.Context) error) error {
					if test.runs {
						return fn(ctx)
					}
					return test.refused
				})
				batch := func(context.Context, []int) (outcomes, error) { return nil, test.refused }
				a := build(t, batch, 2, time.Minute, hooks{}, limitful.WithController(c), limitful.WithObserver(events.observe))
				wantFailures(t, test.refused, enqueue(t, a, 1, 2)...)
				a.Close(limitful.Drain)
				complete := events.of(limitful.ItemComplete)
				if len(complete) != 2 {
					t.Fatalf("%d items announced", len(complete))
				}
				for _, e := range complete {
					if e.Stage != test.want {
						t.Errorf("got stage %q, want %q", e.Stage, test.want)
					}
				}
			})
		})
	}
	t.Run("success without running", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var events recorder
			c := controllerFunc(func(context.Context, func(context.Context) error) error { return nil })
			a := build(t, tenfold, 1, time.Minute, hooks{}, limitful.WithController(c), limitful.WithObserver(events.observe))
			wantRefusals(t, limitful.ErrContractViolation, "", enqueue(t, a, 1)...)
			a.Close(limitful.Drain)
			if got := events.of(limitful.ItemComplete); len(got) != 1 || got[0].Stage != limitful.Queued {
				t.Errorf("unexpected events %+v", got)
			}
		})
	})
	t.Run("through a controller of the package", func(t *testing.T) {
		forBoth(t, func(t *testing.T, build builder) {
			var events recorder
			c := newRate(t, 1, limitful.WithQueueWaitTimeout(time.Second))
			a := build(t, tenfold, 1, time.Minute, hooks{}, limitful.WithController(c), limitful.WithObserver(events.observe))
			other := hold(t.Context(), c)
			late := enqueue(t, a, 1)
			pass(time.Second)
			wantFailures(t, limitful.ErrTimedOut, late...)
			other.finish(nil)
			c.Close(limitful.Drain)
			wantFailures(t, limitful.ErrClosed, enqueue(t, a, 2)...)
			a.Close(limitful.Drain)
			got := events.of(limitful.ItemComplete)
			if len(got) != 2 || got[0].Stage != limitful.QueueWait || got[1].Stage != limitful.Queued {
				t.Errorf("unexpected events %+v", got)
			}
		})
	})
}
