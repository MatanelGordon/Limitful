package examples

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/MatanelGordon/Limitful/go"
)

// logged reports the messages of a logger.
type logged chan string

func (l logged) Enabled(context.Context, slog.Level) bool      { return true }
func (l logged) Handle(_ context.Context, r slog.Record) error { l <- r.Message; return nil }
func (l logged) WithAttrs([]slog.Attr) slog.Handler            { return l }
func (l logged) WithGroup(string) slog.Handler                 { return l }
func (l logged) expect(t *testing.T, want string, press func()) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		press()
		select {
		case got := <-l:
			if got != want {
				t.Fatalf("logged %q, want %q", got, want)
			}
			return
		case <-time.After(10 * time.Millisecond): // not listening yet
		case <-deadline:
			t.Fatalf("%q was not logged", want)
		}
	}
}

func TestSecondPressCancelsTheQueue(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("a Windows process cannot send itself these signals")
	}
	// Keeps a signal that the recipe no longer catches from ending the test.
	ignored := make(chan os.Signal, 1)
	signal.Notify(ignored, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(ignored)
	self, err := os.FindProcess(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	send := func(s os.Signal) func() {
		return func() {
			if err := self.Signal(s); err != nil {
				t.Fatal(err)
			}
		}
	}

	c, err := newGate()
	if err != nil {
		t.Fatal(err)
	}
	const jobs = 9 // eight run and one is queued
	release := make(chan struct{})
	outcomes := make(chan error, jobs)
	for range jobs {
		go func() {
			outcomes <- c.Do(t.Context(), func(context.Context) error { <-release; return nil })
		}()
	}
	for s := c.Snapshot(); s.InFlight+s.Queued < jobs; s = c.Snapshot() {
		runtime.Gosched()
	}

	log := make(logged)
	returned := make(chan struct{})
	go func() { serveUntilSignal(c, slog.New(log)); close(returned) }()
	log.expect(t, "draining", send(syscall.SIGTERM))
	log.expect(t, "cancelling", send(os.Interrupt))
	if err := <-outcomes; !errors.Is(err, limitful.ErrCancelled) || !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("queued job: %v", err)
	}
	select {
	case <-returned:
		t.Fatal("returned while jobs were running")
	default:
	}
	close(release)
	<-returned
	for range jobs - 1 {
		if err := <-outcomes; err != nil {
			t.Errorf("running job within its grace period: %v", err)
		}
	}
}
