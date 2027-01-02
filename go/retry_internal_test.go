package limitful

import (
	"context"
	"errors"
	"slices"
	"testing"
)

// priorities runs every attempt allowed and reports which were marked.
func priorities(t *testing.T, attempts int, options ...RetryOption) []bool {
	t.Helper()
	var marked []bool
	options = append(options, WithAttempts(attempts), WithDelay(0))
	err := RetryDo(t.Context(), func(ctx context.Context) error {
		marked = append(marked, goesFirst(ctx))
		return errors.New("offline")
	}, options...)
	if !errors.Is(err, ErrRetryExhausted) {
		t.Fatal(err)
	}
	return marked
}

// D-016: full priority marks every retry and no first attempt; no priority marks
// nothing.
func TestRetryPriorityMarksRetries(t *testing.T) {
	noDraw := WithRandom(func() float64 { t.Error("drew a random number"); return 0 })
	for _, test := range []struct {
		name    string
		options []RetryOption
		want    []bool
	}{
		{"default", nil, []bool{false, false, false}},
		{"none", []RetryOption{WithRetryPriority(RetryPriorityNone), noDraw}, []bool{false, false, false}},
		{"full", []RetryOption{WithRetryPriority(RetryPriorityFull), noDraw}, []bool{false, true, true}},
	} {
		if got := priorities(t, 3, test.options...); !slices.Equal(got, test.want) {
			t.Errorf("%s: got %v, want %v", test.name, got, test.want)
		}
	}
}

// D-016: probabilistic priority draws once per retry from the given source.
func TestProbabilisticRetryPriorityDraws(t *testing.T) {
	draws := []float64{0.2, 0.5, 0.49, 0.9}
	drawn := 0
	got := priorities(t, 5, WithRetryPriority(RetryPriorityProbabilistic(0.5)), WithRandom(func() float64 {
		drawn++
		return draws[drawn-1]
	}))
	if want := []bool{false, true, false, true, false}; !slices.Equal(got, want) || drawn != len(draws) {
		t.Errorf("got %v after %d draws, want %v", got, drawn, want)
	}
	// The default source works too.
	if got := priorities(t, 4, WithRetryPriority(RetryPriorityProbabilistic(0.5))); got[0] {
		t.Error("the first attempt is marked")
	}
}

func TestAPanickingRandomSourceIsReported(t *testing.T) {
	offline := errors.New("offline")
	err := RetryDo(t.Context(), func(context.Context) error { return offline },
		WithRetryPriority(RetryPriorityProbabilistic(0.5)), WithRandom(func() float64 { panic("boom") }))
	if _, ok := errors.AsType[*PanicError](err); !ok || !errors.Is(err, offline) {
		t.Errorf("got %v", err)
	}
}

// Only the retry that was given the priority has it, not the work it starts.
func TestTheRetryMarkIsNotInherited(t *testing.T) {
	q, err := NewDeferredRetryQueue(func(Event) {})
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	err = RetryDo(t.Context(), func(ctx context.Context) error {
		if calls++; calls == 1 {
			return errors.New("offline")
		}
		if !goesFirst(ctx) {
			t.Error("the retry is not marked")
		}
		return errors.Join(
			RetryDo(ctx, func(ctx context.Context) error {
				if goesFirst(ctx) {
					t.Error("a nested retry inherits the mark")
				}
				return nil
			}),
			q.Submit(ctx, func(ctx context.Context) error {
				if goesFirst(ctx) {
					t.Error("a deferred job inherits the mark")
				}
				return nil
			}))
	}, WithDelay(0), WithRetryPriority(RetryPriorityFull))
	if err != nil {
		t.Error(err)
	}
	q.Close(Drain)
}

// A shutdown may come between the decision to start an attempt and the attempt
// itself. The function then must not run.
func TestCancelPendingStopsAnAttemptThatHasNotBegun(t *testing.T) {
	offline := errors.New("offline")
	for _, test := range []struct {
		name  string
		made  []error
		stage Stage
	}{
		{"first attempt", nil, Queued},
		{"retry", []error{offline}, Executing},
	} {
		t.Run(test.name, func(t *testing.T) {
			var got []Event
			q, err := NewDeferredRetryQueue(func(e Event) { got = append(got, e) })
			if err != nil {
				t.Fatal(err)
			}
			q.mu.Lock()
			job := q.accept(t.Context(), "job-7", func(context.Context) error {
				t.Error("the function ran after the shutdown")
				return nil
			})
			job.attempts.errs, job.started = test.made, len(test.made)
			q.mu.Unlock()
			closed := make(chan struct{})
			go func() { q.Close(CancelPending); close(closed) }()
			<-job.ctx.Done()
			q.run(job)
			<-closed
			if len(got) != 1 {
				t.Fatalf("%d receipts", len(got))
			}
			e, ok := errors.AsType[*Error](got[0].Err)
			if !ok || e.Kind != ErrCancelled || e.Stage != test.stage || !errors.Is(e, ErrClosed) || got[0].Attempts != len(test.made) {
				t.Errorf("got %+v", got[0])
			}
		})
	}
}
