package limitful_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// JO-021, JO-031: a shared job that every caller has left is not started, even
// when the slot frees before any of them has noticed. While one caller is left,
// the job runs.
func TestSharedJobWithoutCallersNeverStarts(t *testing.T) {
	gone := errors.New("gone home")
	scoped := func(t *testing.T) []limitful.RateOption {
		provider, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(provider.Close)
		return []limitful.RateOption{limitful.WithSynchronization(provider.Scope("work"))}
	}
	for name, options := range map[string]func(*testing.T) []limitful.RateOption{
		"local":      func(*testing.T) []limitful.RateOption { return nil },
		"on a scope": scoped,
	} {
		for _, stays := range []bool{false, true} {
			t.Run(name, func(t *testing.T) {
				for range 50 {
					synctest.Test(t, func(t *testing.T) {
						c := newRate(t, 1, options(t)...)
						defer c.Close(limitful.Drain)
						l := share(c)
						ctx, cancel := context.WithCancelCause(t.Context())
						release := make(chan struct{})
						running := submit(t.Context(), c, func(context.Context) error {
							<-release
							cancel(gone)
							return nil
						})
						synctest.Wait()
						leaver := l.start(ctx, "a")
						var stayer <-chan answer
						if stays {
							stayer = l.start(t.Context(), "a")
						}
						close(release)
						wantNil(t, <-running)
						if stays {
							<-l.entered
							synctest.Wait() // the other caller has left by now
							l.release <- answer{value: "dark"}
							wantAnswer(t, stayer, "dark")
						}
						left := <-leaver
						if !errors.Is(left.err, limitful.ErrCancelled) || !errors.Is(left.err, gone) {
							t.Errorf("the caller that left got %v", left.err)
						}
						if !stays {
							wantRefusal(t, left.err, limitful.ErrCancelled, limitful.Queued)
							if n := l.runs.Load(); n != 0 {
								t.Errorf("%d executions for nobody", n)
							}
						}
					})
					if t.Failed() {
						return
					}
				}
			})
		}
	}
}

// JO-031, JO-021: a job whose claim is on its way to the scope is still queued.
// A call with its key joins it, and a caller that leaves does not wait for it.
func TestSharedJobBeingClaimedIsStillQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		scope := newManualScope()
		c := newRate(t, 1, limitful.WithSynchronization(scope), limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		l := share(c)
		ctx, cancel := context.WithCancel(t.Context())
		first := l.start(ctx, "a")
		claim := <-scope.questions
		second := l.start(t.Context(), "a")
		if n := len(events.of(limitful.CallCoalesced)); n != 1 {
			t.Fatalf("%d calls joined the job being claimed, want 1", n)
		}
		cancel()
		synctest.Wait()
		select {
		case left := <-first:
			wantRefusal(t, left.err, limitful.ErrCancelled, limitful.Queued)
		default:
			t.Error("the caller that left still waits for the claim")
		}
		claim.grant()
		<-l.entered
		l.release <- answer{value: "dark"}
		wantAnswer(t, second, "dark")
	})
}
