package limitful

import (
	"context"
	"errors"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

func newSampleCall(fn WorkerSampler) *sampleCall {
	return &sampleCall{fn: fn, clock: systemClock{}, timeout: time.Second}
}

func TestSampleCallReturnsTheCountForTheGivenSnapshot(t *testing.T) {
	s := newSampleCall(func(_ context.Context, now WorkerSnapshot) (int, error) { return now.Workers * 2, nil })
	if n, err := s.sample(t.Context(), WorkerSnapshot{Workers: 3}); n != 6 || err != nil {
		t.Errorf("got %d, %v", n, err)
	}
}

// PW-032: an invalid value is refused instead of being read as a count.
func TestSampleCallRefusesANegativeCount(t *testing.T) {
	s := newSampleCall(func(context.Context, WorkerSnapshot) (int, error) { return -1, nil })
	if _, err := s.sample(t.Context(), WorkerSnapshot{}); !errors.Is(err, ErrContractViolation) {
		t.Errorf("got %v", err)
	}
}

// PW-033: whatever way the sampler fails, the owner gets an error.
func TestSampleCallFailuresAreTaskErrors(t *testing.T) {
	broken := errors.New("broken")
	for name, test := range map[string]struct {
		fn      WorkerSampler
		matches func(error) bool
	}{
		"error": {
			func(context.Context, WorkerSnapshot) (int, error) { return 5, broken },
			func(err error) bool { return errors.Is(err, broken) },
		},
		"panic": {
			func(context.Context, WorkerSnapshot) (int, error) { panic("boom") },
			func(err error) bool { p, ok := errors.AsType[*PanicError](err); return ok && p.Value == "boom" },
		},
		"goexit": {
			func(context.Context, WorkerSnapshot) (int, error) { runtime.Goexit(); return 0, nil },
			func(err error) bool { return errors.Is(err, errGoexit) },
		},
	} {
		n, err := newSampleCall(test.fn).sample(t.Context(), WorkerSnapshot{})
		if _, ok := errors.AsType[*TaskError](err); !ok || !test.matches(err) || n != 0 {
			t.Errorf("%s: got %d, %v", name, n, err)
		}
	}
}

// PW-034, PW-035: a sampler that ignores its context is given up on at the
// timeout, and no second call starts until the first has really returned.
func TestSampleCallNeverOverlapsAnAbandonedCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release, calls := make(chan struct{}), 0
		s := newSampleCall(func(context.Context, WorkerSnapshot) (int, error) {
			calls++
			<-release
			return 4, nil
		})
		began := time.Now()
		if _, err := s.sample(t.Context(), WorkerSnapshot{}); !errors.Is(err, ErrTimedOut) {
			t.Errorf("first call: %v", err)
		}
		if waited := time.Since(began); waited != time.Second {
			t.Errorf("gave up after %v", waited)
		}
		if _, err := s.sample(t.Context(), WorkerSnapshot{}); !errors.Is(err, errSampling) {
			t.Errorf("overlapping call: %v", err)
		}
		synctest.Wait()
		if calls != 1 {
			t.Errorf("%d calls while the first still runs", calls)
		}
		close(release)
		s.wait()
		if n, err := s.sample(t.Context(), WorkerSnapshot{}); n != 4 || err != nil {
			t.Errorf("after the first call returned: %d, %v", n, err)
		}
	})
}

func TestSampleCallStopsWithItsOwner(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	calls := 0
	s := newSampleCall(func(ctx context.Context, _ WorkerSnapshot) (int, error) {
		calls++
		cancel()
		<-ctx.Done()
		return 2, nil
	})
	for range 2 {
		if _, err := s.sample(ctx, WorkerSnapshot{}); !errors.Is(err, context.Canceled) {
			t.Errorf("got %v", err)
		}
		s.wait()
	}
	if calls != 1 {
		t.Errorf("%d calls, want none after the owner stopped", calls)
	}
}
