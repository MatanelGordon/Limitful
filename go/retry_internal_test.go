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
		marked = append(marked, retryPriorityFrom(ctx))
		return errors.New("offline")
	}, options...)
	if !errors.Is(err, ErrRetryExhausted) {
		t.Fatal(err)
	}
	return marked
}

// RD-017, RD-018: full priority marks every retry and no first attempt; no
// priority marks nothing. Ordering is the controller's part.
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

// RD-019: probabilistic priority draws once per retry from the given source.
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
